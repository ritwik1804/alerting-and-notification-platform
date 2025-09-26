# app.py
import threading
from datetime import date, datetime, timedelta
from enum import Enum
from typing import List, Optional

from fastapi import Body, FastAPI, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import Boolean, Column, Date, DateTime
from sqlalchemy import Enum as SAEnum
from sqlalchemy import ForeignKey, Integer, String, Text, create_engine, func
from sqlalchemy.orm import (Session, declarative_base, relationship,
                            sessionmaker)

# ---------- Database setup ----------
DATABASE_URL = "sqlite:///./alerts.db"
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
Base = declarative_base()
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)


# ---------- Domain Enums ----------
class SeverityEnum(str, Enum):
    INFO = "Info"
    WARNING = "Warning"
    CRITICAL = "Critical"


class DeliveryTypeEnum(str, Enum):
    INAPP = "InApp"
    # future: EMAIL = "Email", SMS = "SMS"


# ---------- Models ----------
class TeamModel(Base):
    __tablename__ = "teams"
    id = Column(Integer, primary_key=True)
    name = Column(String, unique=True, nullable=False)
    users = relationship("UserModel", back_populates="team")


class UserModel(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True)
    name = Column(String, nullable=False)
    team_id = Column(Integer, ForeignKey("teams.id"), nullable=True)
    is_admin = Column(Boolean, default=False)

    team = relationship("TeamModel", back_populates="users")
    notifications = relationship("NotificationDeliveryModel", back_populates="user")
    preferences = relationship("UserAlertPreferenceModel", back_populates="user")


class AlertModel(Base):
    __tablename__ = "alerts"
    id = Column(Integer, primary_key=True)
    title = Column(String, nullable=False)
    message = Column(Text, nullable=False)
    severity = Column(SAEnum(SeverityEnum), nullable=False)
    delivery = Column(SAEnum(DeliveryTypeEnum), nullable=False, default=DeliveryTypeEnum.INAPP)
    start_at = Column(DateTime, default=datetime.utcnow)
    expiry_at = Column(DateTime, nullable=True)
    reminders_enabled = Column(Boolean, default=True)
    archived = Column(Boolean, default=False)

    # visibility:
    # - org_wide: when True -> everyone
    org_wide = Column(Boolean, default=False)
    # - team visibility: comma separated team ids (simple MVP)
    team_ids = Column(String, nullable=True)  # e.g. "1,3"
    # - user visibility: comma separated user ids
    user_ids = Column(String, nullable=True)


class NotificationDeliveryModel(Base):
    __tablename__ = "notification_deliveries"
    id = Column(Integer, primary_key=True)
    alert_id = Column(Integer, ForeignKey("alerts.id"))
    user_id = Column(Integer, ForeignKey("users.id"))
    delivered_at = Column(DateTime, default=datetime.utcnow)
    read = Column(Boolean, default=False)

    alert = relationship("AlertModel")
    user = relationship("UserModel", back_populates="notifications")


class UserAlertPreferenceModel(Base):
    __tablename__ = "user_alert_preferences"
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"))
    alert_id = Column(Integer, ForeignKey("alerts.id"))
    snoozed_for_date = Column(Date, nullable=True)  # snoozed date (snooze by date)
    read = Column(Boolean, default=False)

    user = relationship("UserModel", back_populates="preferences")
    alert = relationship("AlertModel")


# create tables
Base.metadata.create_all(bind=engine)


# ---------- Pydantic Schemas ----------
class AlertCreateSchema(BaseModel):
    title: str
    message: str
    severity: SeverityEnum
    delivery: DeliveryTypeEnum = DeliveryTypeEnum.INAPP
    start_at: Optional[datetime] = None
    expiry_at: Optional[datetime] = None
    reminders_enabled: bool = True
    org_wide: bool = False
    team_ids: Optional[List[int]] = None
    user_ids: Optional[List[int]] = None


class AlertUpdateSchema(BaseModel):
    title: Optional[str]
    message: Optional[str]
    severity: Optional[SeverityEnum]
    start_at: Optional[datetime]
    expiry_at: Optional[datetime]
    reminders_enabled: Optional[bool]
    archived: Optional[bool]
    org_wide: Optional[bool]
    team_ids: Optional[List[int]]
    user_ids: Optional[List[int]]


class AlertOut(BaseModel):
    id: int
    title: str
    message: str
    severity: SeverityEnum
    start_at: datetime
    expiry_at: Optional[datetime]
    reminders_enabled: bool
    archived: bool
    org_wide: bool
    team_ids: Optional[List[int]]
    user_ids: Optional[List[int]]

    class Config:
        orm_mode = True


class UserOut(BaseModel):
    id: int
    name: str
    team_id: Optional[int]
    is_admin: bool

    class Config:
        orm_mode = True


# ---------- Utilities ----------
def parse_csv_ids(s: Optional[str]) -> Optional[List[int]]:
    if not s:
        return None
    try:
        return [int(x) for x in s.split(",") if x.strip()]
    except:
        return None


def csv_from_list(lst: Optional[List[int]]) -> Optional[str]:
    if not lst:
        return None
    return ",".join(str(int(x)) for x in lst)


# ---------- Notification Channel Strategy (Strategy Pattern) ----------
class NotificationChannel:
    """Abstract channel"""
    def send(self, user: UserModel, alert: AlertModel, session: Session):
        raise NotImplementedError


class InAppChannel(NotificationChannel):
    def send(self, user: UserModel, alert: AlertModel, session: Session):
        # create a NotificationDelivery log and (in real app) push to websocket/DB
        nd = NotificationDeliveryModel(alert_id=alert.id, user_id=user.id, delivered_at=datetime.utcnow())
        session.add(nd)
        session.commit()
        # optionally update user preference row if doesn't exist
        pref = session.query(UserAlertPreferenceModel).filter_by(user_id=user.id, alert_id=alert.id).first()
        if not pref:
            pref = UserAlertPreferenceModel(user_id=user.id, alert_id=alert.id, read=False)
            session.add(pref)
            session.commit()
        return nd


# Strategy registry to allow easy addition of channels
CHANNELS = {
    DeliveryTypeEnum.INAPP: InAppChannel(),
    # future: map other delivery types to implementations
}


# ---------- Repositories & Services (SRP / modular) ----------
class AlertService:
    def __init__(self, db: Session):
        self.db = db

    def create_alert(self, data: AlertCreateSchema) -> AlertModel:
        alert = AlertModel(
            title=data.title,
            message=data.message,
            severity=data.severity,
            delivery=data.delivery,
            start_at=data.start_at or datetime.utcnow(),
            expiry_at=data.expiry_at,
            reminders_enabled=data.reminders_enabled,
            org_wide=data.org_wide,
            team_ids=csv_from_list(data.team_ids),
            user_ids=csv_from_list(data.user_ids),
        )
        self.db.add(alert)
        self.db.commit()
        self.db.refresh(alert)
        return alert

    def update_alert(self, alert_id: int, data: AlertUpdateSchema) -> AlertModel:
        alert = self.db.query(AlertModel).filter_by(id=alert_id).first()
        if not alert:
            raise HTTPException(status_code=404, detail="Alert not found")
        for k, v in data.dict(exclude_unset=True).items():
            if k in ("team_ids", "user_ids") and v is not None:
                setattr(alert, k, csv_from_list(v))
            else:
                setattr(alert, k, v)
        self.db.commit()
        self.db.refresh(alert)
        return alert

    def list_alerts(self, severity: Optional[SeverityEnum] = None, active_only: Optional[bool] = None) -> List[AlertModel]:
        q = self.db.query(AlertModel)
        if severity:
            q = q.filter(AlertModel.severity == severity)
        if active_only:
            now = datetime.utcnow()
            q = q.filter(AlertModel.start_at <= now).filter((AlertModel.expiry_at == None) | (AlertModel.expiry_at >= now))
        return q.all()


class DeliveryService:
    def __init__(self, db: Session):
        self.db = db

    def _eligible_users_for_alert(self, alert: AlertModel) -> List[UserModel]:
        # returns users who should get the alert based on visibility
        q = self.db.query(UserModel)
        if alert.org_wide:
            return q.all()
        user_ids = parse_csv_ids(alert.user_ids)
        team_ids = parse_csv_ids(alert.team_ids)

        filters = []
        out = []
        if user_ids:
            out += q.filter(UserModel.id.in_(user_ids)).all()
        if team_ids:
            out += q.filter(UserModel.team_id.in_(team_ids)).all()

        # dedupe
        unique = {u.id: u for u in out}.values()
        return list(unique)

    def send_alert_to_user(self, user: UserModel, alert: AlertModel):
        # check snooze for today
        pref = self.db.query(UserAlertPreferenceModel).filter_by(user_id=user.id, alert_id=alert.id).first()
        today = date.today()
        if pref and pref.snoozed_for_date == today:
            return None  # snoozed today
        # send through channel
        channel = CHANNELS.get(alert.delivery)
        if not channel:
            return None
        nd = channel.send(user, alert, session=self.db)
        return nd

    def trigger_reminders_for_alert(self, alert: AlertModel) -> int:
        """Send notifications to eligible users respecting snooze and expiry.
        Returns number of deliveries created."""
        if alert.archived or not alert.reminders_enabled:
            return 0
        now = datetime.utcnow()
        if alert.start_at and alert.start_at > now:
            return 0
        if alert.expiry_at and alert.expiry_at < now:
            return 0

        users = self._eligible_users_for_alert(alert)
        sent = 0
        for u in users:
            nd = self.send_alert_to_user(u, alert)
            if nd:
                sent += 1
        return sent


# ---------- API & Application ----------
app = FastAPI(title="Alerting & Notification MVP")


# Dependency helper
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# ---------- Seed data helper ----------
def seed_data():
    db = SessionLocal()
    if db.query(UserModel).count() > 0:
        db.close()
        return
    # Teams
    t1 = TeamModel(name="Engineering")
    t2 = TeamModel(name="Marketing")
    db.add_all([t1, t2])
    db.commit()

    # Users
    u1 = UserModel(name="Alice (Admin)", team=t1, is_admin=True)
    u2 = UserModel(name="Bob", team=t1)
    u3 = UserModel(name="Carol", team=t2)
    u4 = UserModel(name="Dave", team=None)
    db.add_all([u1, u2, u3, u4])
    db.commit()

    # Sample alert: org wide
    a1 = AlertModel(
        title="Planned maintenance",
        message="We will have a 30-min maintenance window.",
        severity=SeverityEnum.INFO,
        delivery=DeliveryTypeEnum.INAPP,
        start_at=datetime.utcnow() - timedelta(hours=1),
        expiry_at=datetime.utcnow() + timedelta(days=1),
        org_wide=True
    )

    # Sample alert: team specific
    a2 = AlertModel(
        title="Deploy failed",
        message="Deploy failed in staging. Engineers please investigate.",
        severity=SeverityEnum.WARNING,
        delivery=DeliveryTypeEnum.INAPP,
        start_at=datetime.utcnow() - timedelta(minutes=30),
        expiry_at=datetime.utcnow() + timedelta(hours=6),
        team_ids=str(t1.id)
    )

    db.add_all([a1, a2])
    db.commit()
    db.close()


# call seed at startup
seed_data()


# ---------- Admin APIs ----------
@app.post("/admin/alerts", response_model=AlertOut)
def create_alert(payload: AlertCreateSchema):
    db = next(get_db())
    svc = AlertService(db)
    alert = svc.create_alert(payload)
    return AlertOut(
        id=alert.id,
        title=alert.title,
        message=alert.message,
        severity=alert.severity,
        start_at=alert.start_at,
        expiry_at=alert.expiry_at,
        reminders_enabled=alert.reminders_enabled,
        archived=alert.archived,
        delivery=alert.delivery,
        org_wide=alert.org_wide,
        team_ids=parse_csv_ids(alert.team_ids),
        user_ids=parse_csv_ids(alert.user_ids),
    )


@app.patch("/admin/alerts/{alert_id}", response_model=AlertOut)
def update_alert(alert_id: int, payload: AlertUpdateSchema):
    db = next(get_db())
    svc = AlertService(db)
    alert = svc.update_alert(alert_id, payload)
    return AlertOut(
        id=alert.id,
        title=alert.title,
        message=alert.message,
        severity=alert.severity,
        start_at=alert.start_at,
        expiry_at=alert.expiry_at,
        reminders_enabled=alert.reminders_enabled,
        archived=alert.archived,
        delivery=alert.delivery,
        org_wide=alert.org_wide,
        team_ids=parse_csv_ids(alert.team_ids),
        user_ids=parse_csv_ids(alert.user_ids),
    )


@app.get("/admin/alerts", response_model=List[AlertOut])
def list_alerts(severity: Optional[SeverityEnum] = Query(None), active_only: Optional[bool] = Query(False)):
    db = next(get_db())
    svc = AlertService(db)
    alerts = svc.list_alerts(severity=severity, active_only=active_only)
    result = []
    for a in alerts:
        result.append(AlertOut(
            id=a.id,
            title=a.title,
            message=a.message,
            severity=a.severity,
            start_at=a.start_at,
            expiry_at=a.expiry_at,
            reminders_enabled=a.reminders_enabled,
            archived=a.archived,
            delivery=a.delivery,
            org_wide=a.org_wide,
            team_ids=parse_csv_ids(a.team_ids),
            user_ids=parse_csv_ids(a.user_ids),
        ))
    return result


# Admin endpoint to see summary / tracking (basic)
@app.get("/admin/alerts/{alert_id}/status")
def alert_status(alert_id: int):
    db = next(get_db())
    alert = db.query(AlertModel).filter_by(id=alert_id).first()
    if not alert:
        raise HTTPException(404, "Alert not found")
    # deliveries count and snoozed counts
    deliveries = db.query(NotificationDeliveryModel).filter_by(alert_id=alert_id).count()
    snoozed_count = db.query(UserAlertPreferenceModel).filter_by(alert_id=alert_id).filter(UserAlertPreferenceModel.snoozed_for_date == date.today()).count()
    return {
        "alert_id": alert_id,
        "deliveries": deliveries,
        "snoozed_today": snoozed_count,
        "archived": alert.archived,
        "reminders_enabled": alert.reminders_enabled
    }


# ---------- User APIs ----------
@app.get("/users", response_model=List[UserOut])
def list_users():
    db = next(get_db())
    return db.query(UserModel).all()


@app.get("/users/{user_id}/alerts", response_model=List[AlertOut])
def fetch_user_alerts(user_id: int, include_snoozed: bool = Query(False)):
    """
    Returns list of active alerts for user (respecting visibility and not expired).
    You can inspect snoozed items by setting include_snoozed=True.
    """
    db = next(get_db())
    user = db.query(UserModel).filter_by(id=user_id).first()
    if not user:
        raise HTTPException(404, "User not found")
    now = datetime.utcnow()
    alerts = db.query(AlertModel).filter(AlertModel.archived == False).filter(AlertModel.start_at <= now).filter((AlertModel.expiry_at == None) | (AlertModel.expiry_at >= now)).all()
    visible = []
    for a in alerts:
        in_vis = False
        if a.org_wide:
            in_vis = True
        else:
            user_ids = parse_csv_ids(a.user_ids) or []
            team_ids = parse_csv_ids(a.team_ids) or []
            if user.id in user_ids or (user.team_id and user.team_id in team_ids):
                in_vis = True
        if not in_vis:
            continue
        # check snooze
        pref = db.query(UserAlertPreferenceModel).filter_by(user_id=user.id, alert_id=a.id).first()
        if pref and pref.snoozed_for_date == date.today() and not include_snoozed:
            continue
        visible.append(AlertOut(
            id=a.id,
            title=a.title,
            message=a.message,
            severity=a.severity,
            start_at=a.start_at,
            expiry_at=a.expiry_at,
            reminders_enabled=a.reminders_enabled,
            archived=a.archived,
            delivery=a.delivery,
            org_wide=a.org_wide,
            team_ids=parse_csv_ids(a.team_ids),
            user_ids=parse_csv_ids(a.user_ids),
        ))
    return visible


@app.post("/users/{user_id}/alerts/{alert_id}/snooze")
def snooze_alert(user_id: int, alert_id: int):
    """
    Snooze this alert for the rest of the day. Next day reminders resume automatically.
    """
    db = next(get_db())
    pref = db.query(UserAlertPreferenceModel).filter_by(user_id=user_id, alert_id=alert_id).first()
    if not pref:
        pref = UserAlertPreferenceModel(user_id=user_id, alert_id=alert_id)
        db.add(pref)
    pref.snoozed_for_date = date.today()
    db.commit()
    return {"status": "snoozed", "snoozed_for_date": pref.snoozed_for_date.isoformat()}


@app.post("/users/{user_id}/alerts/{alert_id}/mark_read")
def mark_read(user_id: int, alert_id: int, read: bool = Body(..., embed=True)):
    db = next(get_db())
    pref = db.query(UserAlertPreferenceModel).filter_by(user_id=user_id, alert_id=alert_id).first()
    if not pref:
        pref = UserAlertPreferenceModel(user_id=user_id, alert_id=alert_id)
        db.add(pref)
    pref.read = read
    db.commit()
    return {"alert_id": alert_id, "user_id": user_id, "read": pref.read}


@app.get("/users/{user_id}/snooze_history")
def snooze_history(user_id: int):
    db = next(get_db())
    prefs = db.query(UserAlertPreferenceModel).filter_by(user_id=user_id).filter(UserAlertPreferenceModel.snoozed_for_date != None).all()
    return [{"alert_id": p.alert_id, "snoozed_for_date": p.snoozed_for_date.isoformat()} for p in prefs]


# ---------- Reminder trigger (demo) ----------
@app.post("/admin/trigger_reminders")
def trigger_all_reminders():
    """
    Demo endpoint to trigger reminders for all active alerts.
    In production this would be run by a scheduler every 2 hours.
    """
    db = next(get_db())
    ds = DeliveryService(db)
    alerts = db.query(AlertModel).filter(AlertModel.archived == False).all()
    total_sent = 0
    report = []
    for a in alerts:
        sent = ds.trigger_reminders_for_alert(a)
        report.append({"alert_id": a.id, "sent": sent})
        total_sent += sent
    return {"total_sent": total_sent, "details": report}


# ---------- Analytics ----------
@app.get("/admin/analytics")
def analytics():
    db = next(get_db())
    total_alerts = db.query(func.count(AlertModel.id)).scalar()
    deliveries = db.query(func.count(NotificationDeliveryModel.id)).scalar()
    # delivered vs read
    delivered_vs_read = db.query(func.count(NotificationDeliveryModel.id), func.sum(func.case([(NotificationDeliveryModel.read == True, 1)], else_=0))).first()
    snoozed_counts = db.query(func.count(UserAlertPreferenceModel.id), UserAlertPreferenceModel.alert_id).group_by(UserAlertPreferenceModel.alert_id).all()
    by_severity = db.query(AlertModel.severity, func.count(AlertModel.id)).group_by(AlertModel.severity).all()
    return {
    "total_alerts": total_alerts,
    "total_deliveries": deliveries,
    "delivered_vs_read": {
        "delivered": delivered_vs_read[0] or 0,
        "read": int(delivered_vs_read[1] or 0)
    },
    "snoozed_counts_per_alert": [{"alert_id": r[1], "count": r[0]} for r in snoozed_counts],
    "by_severity": [{ "severity": s.value, "count": c } for (s, c) in by_severity]
}   

    "by_severity": [{ "severity": s.value, "count": c } for (s, c) in by_severity]   
}   
    "by_severity": [{ "severity": s.value, "count": c } for (s, c) in by_severity]   
}   

