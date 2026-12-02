'''
These will be format of the messages exchanged between 
the publisher and the subscriber.

Application events carried by the distributed Pub/Sub System.
'''
from typing import Literal
from pydantic import BaseModel, Field


class TrackStartedEvent(BaseModel):
    event_type: Literal["track_started"]
    track_name: str
    artist: str
    album: str | None = None

class NewReleaseEvent(BaseModel):
    event_type: Literal["new_release"]
    track_name: str
    artist: str
    album: str | None = None

class JamInviteEvent(BaseModel):
    event_type: Literal["jam_invite"]
    jam_id: str
    host: str

class JamTrackAddedEvent(BaseModel):
    event_type: Literal["jam_track_added"]
    jam_id: str
    track_name: str
    artist: str
    album: str | None = None
    added_by: str

class JamMemberJoinedEvent(BaseModel):
    event_type: Literal["jam_member_joined"]
    jam_id: str
    member: str

class JamMemberLeftEvent(BaseModel):
    event_type: Literal["jam_member_left"]
    jam_id: str
    member: str

# Supported event types share the same publication format
SpotifyEvent = (
    TrackStartedEvent 
    | NewReleaseEvent
    | JamInviteEvent
    | JamTrackAddedEvent
    | JamMemberJoinedEvent
    | JamMemberLeftEvent
)

# Publication adds distributed message metadata to an application event.
class Publication(BaseModel):
    message_id: str
    topic: str
    message: SpotifyEvent
    origin: str
    lamport_timestamp: int
    origin_broker: str | None = None
    origin_sequence: int | None = None
    created_at: float | None = None
    
class BrokerInfo(BaseModel):
    broker_id: str
    host: str
    http_port: int
    peer_port: int
    priority: int

# Subscription associates one user with a Pub/Sub topic
class Subscription(BaseModel):
    subscriber_id: str
    topic: str

# The broker assigns the message Id and Lamport timestamp after this request.
class PublishRequest(BaseModel):
    topic: str
    message: SpotifyEvent
    origin: str


class Acknowledgment(BaseModel):
    message_ids: list[str] = Field(min_length=1, max_length=1000)
