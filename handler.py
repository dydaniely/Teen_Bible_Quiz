"""Teen Bible Quiz buzzer backend: one Lambda behind an API Gateway WebSocket API.

Routes: $connect, $disconnect, joinRoom, startQuestion, buzz, judge, closeQuestion.
The first buzz is decided by a DynamoDB conditional write, never by client clocks.
"""
import json
import os
import random
import string
import time
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError

ddb = boto3.resource("dynamodb")
ROOMS = ddb.Table(os.environ["ROOMS_TABLE"])
CONNS = ddb.Table(os.environ["CONNS_TABLE"])
QUESTION_SECONDS = int(os.environ.get("QUESTION_SECONDS", "20"))

with open(os.path.join(os.path.dirname(__file__), "questions.json"), encoding="utf-8") as f:
    QUESTIONS = json.load(f)


def _plain(o):
    if isinstance(o, Decimal):
        return int(o)
    if isinstance(o, set):
        return sorted(o)
    raise TypeError(type(o))


def _api(event):
    rc = event["requestContext"]
    return boto3.client(
        "apigatewaymanagementapi",
        endpoint_url=f"https://{rc['domainName']}/{rc['stage']}",
    )


def _send(api, cid, msg):
    try:
        api.post_to_connection(ConnectionId=cid, Data=json.dumps(msg, default=_plain).encode())
    except ClientError as e:
        if e.response["Error"]["Code"] == "GoneException":
            CONNS.delete_item(Key={"connectionId": cid})


def _members(room_id):
    r = CONNS.query(IndexName="byRoom", KeyConditionExpression="roomId = :r",
                    ExpressionAttributeValues={":r": room_id})
    return r["Items"]


def _broadcast(api, room_id, msg):
    for m in _members(room_id):
        _send(api, m["connectionId"], msg)


def _state_msg(room):
    return {
        "type": "state",
        "roomId": room["roomId"],
        "state": room.get("state", "idle"),
        "qIndex": room.get("qIndex", -1),
        "buzzedBy": room.get("buzzedBy"),
        "lockedOut": sorted(room.get("lockedOut", [])),
        "scores": room.get("scores", {}),
        "endsAt": room.get("endsAt", 0),
    }


def _conn(cid):
    return CONNS.get_item(Key={"connectionId": cid}).get("Item")


def _room(room_id):
    return ROOMS.get_item(Key={"roomId": room_id}).get("Item")


def _new_code():
    return "".join(random.choices(string.ascii_uppercase, k=4))


def lambda_handler(event, _ctx):
    rc = event["requestContext"]
    route, cid = rc["routeKey"], rc["connectionId"]
    body = json.loads(event.get("body") or "{}")
    ttl = int(time.time()) + 6 * 3600

    if route == "$connect":
        CONNS.put_item(Item={"connectionId": cid, "ttl": ttl})
        return {"statusCode": 200}
    if route == "$disconnect":
        CONNS.delete_item(Key={"connectionId": cid})
        return {"statusCode": 200}

    api = _api(event)
    me = _conn(cid)
    if not me:
        return {"statusCode": 400}

    if route == "joinRoom":
        role = body.get("role", "team")
        if role == "master":
            room_id = _new_code()
            ROOMS.put_item(Item={"roomId": room_id, "state": "idle", "qIndex": -1,
                                 "scores": {}, "ttl": ttl})
        else:
            room_id = str(body.get("roomId", "")).upper()
            if not _room(room_id):
                _send(api, cid, {"type": "error", "message": "Room not found. Check the code."})
                return {"statusCode": 200}
        team = body.get("team")
        CONNS.update_item(
            Key={"connectionId": cid},
            UpdateExpression="SET roomId = :r, #role = :ro, team = :t, #n = :n",
            ExpressionAttributeNames={"#role": "role", "#n": "name"},
            ExpressionAttributeValues={":r": room_id, ":ro": role, ":t": team,
                                       ":n": body.get("name", "")},
        )
        if role == "team" and team:
            ROOMS.update_item(Key={"roomId": room_id},
                              UpdateExpression="SET scores.#t = if_not_exists(scores.#t, :z)",
                              ExpressionAttributeNames={"#t": team},
                              ExpressionAttributeValues={":z": 0})
        _send(api, cid, {"type": "joined", "roomId": room_id, "role": role})
        _broadcast(api, room_id, _state_msg(_room(room_id)))
        return {"statusCode": 200}

    room_id = me.get("roomId")
    if not room_id:
        return {"statusCode": 400}
    is_master = me.get("role") == "master"

    if route == "startQuestion" and is_master:
        room = _room(room_id)
        idx = int(room.get("qIndex", -1)) + 1
        if idx >= len(QUESTIONS):
            _send(api, cid, {"type": "done"})
            return {"statusCode": 200}
        q = QUESTIONS[idx]
        ends = int(time.time()) + QUESTION_SECONDS
        ROOMS.update_item(
            Key={"roomId": room_id},
            UpdateExpression="SET #s = :open, qIndex = :i, endsAt = :e REMOVE buzzedBy, lockedOut",
            ExpressionAttributeNames={"#s": "state"},
            ExpressionAttributeValues={":open": "open", ":i": idx, ":e": ends},
        )
        _broadcast(api, room_id, {"type": "question", "ch": q["ch"], "kind": q["type"],
                                  "points": q["points"], "prompt": q["q"], "endsAt": ends})
        _send(api, cid, {"type": "answer", "answer": q["a"]})
        _broadcast(api, room_id, _state_msg(_room(room_id)))

    elif route == "buzz" and me.get("team"):
        try:
            ROOMS.update_item(
                Key={"roomId": room_id},
                UpdateExpression="SET #s = :ans, buzzedBy = :t",
                ConditionExpression=("#s = :open AND attribute_not_exists(buzzedBy) "
                                     "AND endsAt > :now AND NOT contains(lockedOut, :t)"),
                ExpressionAttributeNames={"#s": "state"},
                ExpressionAttributeValues={":ans": "answering", ":open": "open",
                                           ":t": me["team"], ":now": int(time.time())},
            )
            _broadcast(api, room_id, _state_msg(_room(room_id)))
        except ClientError as e:
            if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            _send(api, cid, {"type": "tooLate"})

    elif route == "judge" and is_master:
        room = _room(room_id)
        team = room.get("buzzedBy")
        if room.get("state") != "answering" or not team:
            return {"statusCode": 200}
        if body.get("correct"):
            pts = QUESTIONS[int(room["qIndex"])]["points"]
            ROOMS.update_item(
                Key={"roomId": room_id},
                UpdateExpression="ADD scores.#t :p SET #s = :closed REMOVE buzzedBy",
                ExpressionAttributeNames={"#t": team, "#s": "state"},
                ExpressionAttributeValues={":p": pts, ":closed": "closed"},
            )
        else:
            teams = {m.get("team") for m in _members(room_id) if m.get("team")}
            locked = set(room.get("lockedOut", set())) | {team}
            new_state = "closed" if teams <= locked else "open"
            ROOMS.update_item(
                Key={"roomId": room_id},
                UpdateExpression="SET #s = :st ADD lockedOut :l REMOVE buzzedBy",
                ExpressionAttributeNames={"#s": "state"},
                ExpressionAttributeValues={":st": new_state, ":l": {team}},
            )
        _broadcast(api, room_id, _state_msg(_room(room_id)))

    elif route == "closeQuestion" and is_master:
        ROOMS.update_item(Key={"roomId": room_id},
                          UpdateExpression="SET #s = :c REMOVE buzzedBy",
                          ExpressionAttributeNames={"#s": "state"},
                          ExpressionAttributeValues={":c": "closed"})
        _broadcast(api, room_id, _state_msg(_room(room_id)))

    return {"statusCode": 200}
