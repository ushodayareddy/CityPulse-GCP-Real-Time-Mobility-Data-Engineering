"""Shared A/B interface: validate_event(kind, record) returns reason codes or []."""
import math
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation

STATES={"BOOKED","DRIVER_ASSIGNED","ARRIVED","STARTED","COMPLETED","CANCELLED"}
EVENT_TYPES={"TRIP_STATUS","GPS","PAYMENT"}
EXPECTED={
 "trips.csv": "trip_id booking_id rider_id driver_id vehicle_id pickup_zone drop_zone booking_time trip_start_time trip_end_time trip_status booking_channel expected_fare".split(),
 "payments.csv": "payment_id trip_id payment_time amount payment_status payment_method transaction_reference".split(),
 "vehicles.csv": "vehicle_id vehicle_type capacity service_zone active_flag".split(),
 "drivers.csv": "driver_id driver_type home_zone active_flag".split(),
 "service_incidents.csv": "incident_id trip_id incident_time incident_type severity resolution_status resolution_time".split(),
 "gps_events.json": "event_id trip_id vehicle_id event_time latitude longitude speed_kmph heading device_id schema_version".split(),
 "stream_events.json": "event_id event_type event_time publish_time schema_version payload".split(),
}
ID=re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")
def identifier(v):
    return isinstance(v,str) and ID.fullmatch(v) is not None
def field_identifier(field, value):
    prefixes={"trip_id":"TRIP","driver_id":"DRV","vehicle_id":"VEH","payment_id":"PAY","event_id":"EVT","rider_id":"RID"}
    if field in prefixes:
        return isinstance(value,str) and re.fullmatch(prefixes[field]+r"\d{6}",value) is not None
    return identifier(value)
def timestamp(v):
    if not isinstance(v,str) or not v.endswith("Z"): return None
    try: return datetime.fromisoformat(v[:-1]+"+00:00")
    except ValueError: return None
def numeric(v,lo,hi, exclusive=False):
    return type(v) in (int,float) and math.isfinite(v) and lo<=v and (v<hi if exclusive else v<=hi)
def money(v):
    try:
        d=Decimal(str(v)); return d.is_finite() and d>=0 and d.as_tuple().exponent>=-2
    except (InvalidOperation,ValueError): return False
def required(row, fields):
    return ["MISSING_FIELD:"+k for k in fields if k not in row]
def validate_event(kind,row):
    if not isinstance(row,dict): return ["NOT_OBJECT"]
    fields=EXPECTED.get(kind)
    if fields is None: return ["UNKNOWN_SOURCE"]
    errors=required(row,fields)
    if errors: return errors
    def check(condition,reason):
        if not condition: errors.append(reason)
    def ids(keys):
        for k in keys: check(field_identifier(k,row.get(k)), "INVALID_ID:"+k)
    for k in fields:
        if k.endswith("_id") or k=="transaction_reference": ids([k])
    for k in fields:
        if k.endswith("_time"):
            optional=(k in {"trip_start_time","trip_end_time"} and row.get("trip_status")=="CANCELLED") or (k=="resolution_time" and row.get("resolution_status")=="OPEN")
            if not (optional and row[k]==""): check(timestamp(row[k]) is not None,"INVALID_TIMESTAMP:"+k)
    if kind=="gps_events.json":
        check(isinstance(row["schema_version"],str) and row["schema_version"]=="1.0","UNSUPPORTED_SCHEMA_VERSION")
        check(numeric(row["latitude"],-90,90),"INVALID_LATITUDE")
        check(numeric(row["longitude"],-180,180),"INVALID_LONGITUDE")
        check(numeric(row["speed_kmph"],0,180),"INVALID_SPEED")
        check(numeric(row["heading"],0,360,True),"INVALID_HEADING")
    elif kind=="stream_events.json":
        check(isinstance(row["schema_version"],str) and row["schema_version"]=="1.0","UNSUPPORTED_SCHEMA_VERSION")
        et=row["event_type"]; payload=row["payload"]
        check(isinstance(et,str) and et in EVENT_TYPES,"UNSUPPORTED_EVENT_TYPE")
        a,b=timestamp(row["event_time"]),timestamp(row["publish_time"])
        if a and b: check(b>=a,"PUBLISH_BEFORE_EVENT")
        if not isinstance(payload,dict): errors.append("INVALID_PAYLOAD")
        elif et=="GPS":
            errors.extend("PAYLOAD:"+e for e in validate_event("gps_events.json",payload))
            check(payload.get("event_id")==row["event_id"],"PAYLOAD_EVENT_ID_MISMATCH")
            check(payload.get("event_time")==row["event_time"],"PAYLOAD_EVENT_TIME_MISMATCH")
        elif et=="PAYMENT":
            errors.extend("PAYLOAD:"+e for e in validate_event("payments.csv",payload))
            check(payload.get("payment_time")==row["event_time"],"PAYLOAD_EVENT_TIME_MISMATCH")
        elif et=="TRIP_STATUS":
            for k in ("trip_id","booking_id","rider_id","driver_id","vehicle_id"):
                check(field_identifier(k,payload.get(k)),"PAYLOAD_INVALID_ID:"+k)
            for k in ("pickup_zone","drop_zone","booking_channel"):
                check(isinstance(payload.get(k),str) and bool(payload[k].strip()),"PAYLOAD_INVALID_FIELD:"+k)
            check(isinstance(payload.get("trip_status"),str) and payload["trip_status"] in STATES,"INVALID_TRIP_STATUS")
            check(type(payload.get("source_sequence")) is int and payload["source_sequence"]>=1,"INVALID_SOURCE_SEQUENCE")
            check(money(payload.get("expected_fare")),"INVALID_FARE")
    elif kind=="trips.csv":
        check(isinstance(row["trip_status"],str) and row["trip_status"] in STATES,"INVALID_TRIP_STATUS")
        check(money(row["expected_fare"]),"INVALID_FARE")
        for k in ("pickup_zone","drop_zone","booking_channel"):
            check(isinstance(row[k],str) and bool(row[k].strip()),"INVALID_FIELD:"+k)
        dates=[timestamp(row[k]) for k in ("booking_time","trip_start_time","trip_end_time")]
        if all(dates): check(dates==sorted(dates),"INVALID_TRIP_TIME_ORDER")
    elif kind=="payments.csv":
        check(money(row["amount"]),"INVALID_AMOUNT")
        check(row["payment_status"] in ("SUCCESS","FAILED","PENDING","REFUNDED"),"INVALID_PAYMENT_STATUS")
        check(row["payment_method"] in ("UPI","CARD","CASH"),"INVALID_PAYMENT_METHOD")
    elif kind=="vehicles.csv":
        check(isinstance(row["capacity"],str) and row["capacity"].isdigit() and 0<int(row["capacity"])<=100,"INVALID_CAPACITY")
        check(row["active_flag"] in ("true","false"),"INVALID_ACTIVE_FLAG")
    elif kind=="drivers.csv": check(row["active_flag"] in ("true","false"),"INVALID_ACTIVE_FLAG")
    elif kind=="service_incidents.csv":
        check(row["severity"] in ("LOW","MEDIUM","HIGH"),"INVALID_SEVERITY")
        check(row["resolution_status"] in ("OPEN","RESOLVED"),"INVALID_RESOLUTION_STATUS")
        a,b=timestamp(row["incident_time"]),timestamp(row["resolution_time"])
        if b and a: check(b>=a,"RESOLUTION_BEFORE_INCIDENT")
    return errors
