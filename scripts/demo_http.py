import json
from datetime import datetime, timedelta
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


def request(port, path, body=None, method="GET"):
    data = json.dumps(body).encode() if body is not None else None
    req = Request(f"http://127.0.0.1:{port}{path}", data=data, method=method,
                  headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=10) as response:
            payload = response.read()
            if response.headers.get_content_type() == "application/json":
                payload = json.loads(payload)
            return response.status, payload
    except HTTPError as error:
        return error.code, error.read()


def get(port, path, **params):
    if params:
        path += "?" + urlencode(params)
    status, data = request(port, path)
    if status != 200:
        raise RuntimeError(f"GET {path}: {status} {data}")
    return data


def booking_body(name, first_slot, index=0):
    day = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    slot = day + timedelta(minutes=30 * (first_slot + index // 20))
    return {"userId": name, "connectorId": f"S{index % 20 // 4 + 1:03d}-C{index % 4 + 1}",
            "slotStart": slot.isoformat()}


def book(body):
    return request(8080, "/api/bookings", body, "POST")
