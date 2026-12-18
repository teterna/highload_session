import argparse
import os
import random
import signal
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from demo_http import book, booking_body, get, request


def wait_for(description, condition, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.2)
    raise AssertionError(description)


def booking_status(booking_id, source="auto"):
    status, result = request(8080, f"/api/bookings/{booking_id}?readFrom={source}")
    if status == 404:
        return None
    assert status == 200, (status, result)
    return result["booking"]["status"]


def payment_status(booking_id):
    status, payment = request(8082, f"/api/payments/{booking_id}")
    return payment["status"] if status == 200 else None


def post(port, path):
    assert request(port, path, method="POST")[0] == 200, path


def main():
    parser = argparse.ArgumentParser(description="Booking and replication checks on the local demo")
    parser.add_argument("--payment-outage", action="store_true",
                        help="pause the payment process started by run-all.sh, then resume it")
    args = parser.parse_args()

    first_slot = random.randrange(48, 48 * 250)
    user = f"test-{time.time_ns()}"
    body = booking_body(user, first_slot)
    with ThreadPoolExecutor(max_workers=20) as pool:
        results = list(pool.map(lambda _: book(body), range(20)))
    assert sorted(status for status, _ in results) == [201] + [409] * 19, results
    booking_id = next(data["id"] for status, data in results if status == 201)
    wait_for("booking was not confirmed", lambda: booking_status(booking_id) == "CONFIRMED")
    wait_for("confirmation notification missing", lambda: any(
        n["type"] == "BOOKING_CONFIRMED" for n in get(8083, "/api/notifications", userId=user)))
    print("OK: one booking from 20 concurrent requests, payment and notification")

    declined = booking_body("fail-" + user, first_slot, index=1)
    status, data = book(declined)
    assert status == 201, (status, data)
    wait_for("declined booking did not release the slot", lambda: booking_status(data["id"]) == "CANCELLED")
    declined["userId"] = user
    status, replacement = book(declined)
    assert status == 201, (status, replacement)
    wait_for("replacement was not confirmed", lambda: booking_status(replacement["id"]) == "CONFIRMED")
    print("OK: declined payment releases the slot")

    wait_for("replica did not catch up", lambda: booking_status(booking_id, "replica") == "CONFIRMED")
    post(8080, "/api/admin/replica/pause")
    try:
        wait_for("replica did not pause",
                 lambda: get(8080, "/api/admin/replication")["replica"]["replay_paused"])
        post(8080, f"/api/bookings/{booking_id}/cancel")
        assert booking_status(booking_id) == "CANCELLED"
        assert booking_status(booking_id, "replica") == "CONFIRMED"
        wait_for("cancelled booking was not refunded", lambda: payment_status(booking_id) == "REFUNDED")
    finally:
        post(8080, "/api/admin/replica/resume")
    wait_for("replica did not catch up after resume", lambda: booking_status(booking_id, "replica") == "CANCELLED")
    print("OK: primary has the latest status during replica lag, cancellation is refunded")

    if args.payment_outage:
        log_dir = Path(os.getenv("EV_LOG_DIR", "logs"))
        pid = int((log_dir / "payment-service.pid").read_text())
        os.kill(pid, signal.SIGSTOP)
        try:
            status, pending = book(booking_body(user, first_slot, index=2))
            assert status == 201, (status, pending)
            wait_for("unpaid booking did not time out",
                     lambda: booking_status(pending["id"]) == "CANCELLED", timeout=90)
        finally:
            os.kill(pid, signal.SIGCONT)
        wait_for("late payment was not refunded", lambda: payment_status(pending["id"]) == "REFUNDED", timeout=40)
        print("OK: timeout and refund after restarting payment processing")


if __name__ == "__main__":
    main()
