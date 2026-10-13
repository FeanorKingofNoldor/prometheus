from apatheon.core.database import get_db_manager
from fastapi import APIRouter

from prometheus.event_desk.storage import Store

router = APIRouter(prefix="/api/event-desk", tags=["event-desk"])


@router.get("")
def event_desk():
    return Store(get_db_manager()).dashboard()


@router.get("/account")
def paper_account():
    from prometheus.event_desk.handover import load

    store = Store(get_db_manager())
    return {"snapshot": load(store, "snapshot"), "handover": load(store, "handover")}
