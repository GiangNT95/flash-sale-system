"""Initial schema: the 7 tables of spec §6 and their indexes.

Revision ID: 0001
Revises:
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

UPGRADE = [
    """
    CREATE TABLE users (
      id          UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
      email       VARCHAR(255) UNIQUE NOT NULL,
      created_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE products (
      id              UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
      name            VARCHAR(255)  NOT NULL,
      description     TEXT,
      price           NUMERIC(12,2) NOT NULL CHECK (price >= 0),
      sale_starts_at  TIMESTAMPTZ   NOT NULL,
      is_active       BOOLEAN       NOT NULL DEFAULT true,
      created_at      TIMESTAMPTZ   NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE inventory (
      product_id  UUID    PRIMARY KEY REFERENCES products(id),
      quantity    INTEGER NOT NULL CHECK (quantity >= 0)
    )
    """,
    "CREATE TYPE order_status AS ENUM ('pending', 'paid', 'failed', 'refunded')",
    """
    CREATE TABLE orders (
      id                  UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
      user_id             UUID          NOT NULL REFERENCES users(id),
      product_id          UUID          NOT NULL REFERENCES products(id),
      quantity            INTEGER       NOT NULL CHECK (quantity = 1),
      unit_price          NUMERIC(12,2) NOT NULL,
      status              order_status  NOT NULL DEFAULT 'pending',
      failure_reason      VARCHAR(32),
      payment_started_at  TIMESTAMPTZ,
      idempotency_key     VARCHAR(128)  NOT NULL,
      created_at          TIMESTAMPTZ   NOT NULL DEFAULT now(),
      CONSTRAINT orders_user_key_uq UNIQUE (user_id, idempotency_key)
    )
    """,
    """
    CREATE UNIQUE INDEX orders_one_active_per_user_product
      ON orders (user_id, product_id) WHERE status IN ('pending', 'paid')
    """,
    "CREATE INDEX orders_pending ON orders (created_at) WHERE status = 'pending'",
    """
    CREATE TABLE order_events (
      id          BIGSERIAL   PRIMARY KEY,
      order_id    UUID        NOT NULL REFERENCES orders(id),
      event_type  VARCHAR(64) NOT NULL,
      payload     JSONB,
      created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    "CREATE INDEX order_events_order_id ON order_events (order_id)",
    "CREATE INDEX order_events_type_created ON order_events (event_type, created_at)",
    """
    CREATE TABLE outbox (
      id            BIGSERIAL   PRIMARY KEY,
      topic         VARCHAR(64) NOT NULL,
      key           VARCHAR(64) NOT NULL,
      payload       JSONB       NOT NULL,
      created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
      published_at  TIMESTAMPTZ,
      failed_at     TIMESTAMPTZ,
      last_error    TEXT
    )
    """,
    """
    CREATE INDEX outbox_unpublished ON outbox (id)
      WHERE published_at IS NULL AND failed_at IS NULL
    """,
    "CREATE INDEX outbox_key ON outbox (key)",
    """
    CREATE TABLE payments (
      order_id     UUID          PRIMARY KEY REFERENCES orders(id),
      status       VARCHAR(16)   NOT NULL CHECK (status IN ('succeeded', 'declined', 'refunded')),
      amount       NUMERIC(12,2) NOT NULL,
      created_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
      refunded_at  TIMESTAMPTZ
    )
    """,
    "CREATE INDEX payments_created ON payments (created_at)",
]


def upgrade() -> None:
    for statement in UPGRADE:
        op.execute(statement)


def downgrade() -> None:
    for table in (
        "payments",
        "outbox",
        "order_events",
        "orders",
        "inventory",
        "products",
        "users",
    ):
        op.execute(f"DROP TABLE {table}")
    op.execute("DROP TYPE order_status")
