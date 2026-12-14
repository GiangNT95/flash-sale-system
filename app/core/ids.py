"""Fixed ids shared by the seed script and the load test."""

import uuid

NAMESPACE = uuid.UUID("6f1c1d0e-7a53-4b2f-9b51-3f0a2c9d8e41")
DEMO_USER_ID = uuid.UUID("3fa85f64-5717-4562-b3fc-2c963f66afa6")
LOADTEST_USERS = 1000


def loadtest_user_id(i: int) -> uuid.UUID:
    return uuid.uuid5(NAMESPACE, f"loadtest-user-{i}")
