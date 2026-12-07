-- =============================================================================
-- Verisim — Grocery Industry Database
-- Database: grocery  (one DB per industry in the verisim-base postgres)
-- Schemas: hr, pos, timeclock, ordering, fulfillment, transport, inv, control
--          hr/pos/inv follow gas_station patterns; new schemas model the
--          full supply chain from store ordering through warehouse fulfillment
--          and truck delivery.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Schemas
-- ---------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS hr;
CREATE SCHEMA IF NOT EXISTS pos;
CREATE SCHEMA IF NOT EXISTS timeclock;
CREATE SCHEMA IF NOT EXISTS ordering;
CREATE SCHEMA IF NOT EXISTS fulfillment;
CREATE SCHEMA IF NOT EXISTS transport;
CREATE SCHEMA IF NOT EXISTS inv;
CREATE SCHEMA IF NOT EXISTS control;

-- ---------------------------------------------------------------------------
-- HR Schema — source of truth for locations and employees
-- ---------------------------------------------------------------------------

CREATE TABLE hr.locations (
    location_id     UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    name            VARCHAR(100) NOT NULL,
    address         VARCHAR(200) NOT NULL,
    city            VARCHAR(100) NOT NULL,
    state           CHAR(2)      NOT NULL,
    zip             VARCHAR(10)  NOT NULL,
    phone           VARCHAR(20),
    opened_date     DATE         NOT NULL,
    location_type   VARCHAR(20)  NOT NULL CHECK (location_type IN ('store', 'warehouse', 'dc')),
    store_sqft      INTEGER,
    num_aisles      INTEGER,
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    latitude        NUMERIC(9,6),  -- added for transport distance computation (verisim#13)
    longitude       NUMERIC(9,6),  -- added for transport distance computation (verisim#13)
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE hr.employees (
    employee_id         UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    location_id         UUID         NOT NULL REFERENCES hr.locations(location_id),
    first_name          VARCHAR(100) NOT NULL,
    last_name           VARCHAR(100) NOT NULL,
    email               VARCHAR(255) NOT NULL UNIQUE,
    hire_date           DATE         NOT NULL,
    termination_date    DATE,
    department          VARCHAR(50)  NOT NULL CHECK (department IN (
                            'store', 'produce', 'deli', 'bakery', 'meat',
                            'warehouse', 'management', 'transport')),
    job_title           VARCHAR(100) NOT NULL,
    hourly_rate         NUMERIC(8,2) NOT NULL,
    status              VARCHAR(20)  NOT NULL DEFAULT 'active'
                            CHECK (status IN ('active', 'terminated', 'on_leave')),
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- POS Schema — point-of-sale system
-- ---------------------------------------------------------------------------

CREATE TABLE pos.departments (
    department_id   UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    name            VARCHAR(100) NOT NULL UNIQUE,
    code            VARCHAR(10)  NOT NULL UNIQUE,
    manager_id      UUID         REFERENCES hr.employees(employee_id),
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE pos.products (
    product_id      UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    sku             VARCHAR(50)  NOT NULL UNIQUE,
    upc             VARCHAR(14)  UNIQUE,
    name            VARCHAR(200) NOT NULL,
    brand           VARCHAR(100),
    department_id   UUID         NOT NULL REFERENCES pos.departments(department_id),
    category        VARCHAR(100) NOT NULL,
    subcategory     VARCHAR(100),
    unit_size       VARCHAR(50),
    unit_of_measure VARCHAR(20)  NOT NULL DEFAULT 'each'
                        CHECK (unit_of_measure IN ('each', 'lb', 'oz', 'kg', 'pack', 'case')),
    cost            NUMERIC(8,4) NOT NULL,
    current_price   NUMERIC(8,2) NOT NULL,
    -- The price this SKU is normally sold at: the pivot of its demand curve.
    -- current_price is the price of record, which may be a weekly-ad
    -- promoted price; reference_price is the unshelved everyday price. NULL
    -- on a row that predates t_08deeddf means "same as current_price".
    reference_price NUMERIC(8,2),
    -- This SKU's own price sensitivity: units ~ (price/reference_price) **
    -- price_elasticity. Negative = ordinary retail demand (raise the price,
    -- sell fewer). NULL falls back to pricing.default_price_elasticity.
    price_elasticity NUMERIC(4,3),
    is_organic      BOOLEAN      NOT NULL DEFAULT FALSE,
    is_local        BOOLEAN      NOT NULL DEFAULT FALSE,
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    is_perishable   BOOLEAN      NOT NULL DEFAULT FALSE,
    shelf_life_days SMALLINT,
    is_on_ad        BOOLEAN      NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE pos.price_history (
    price_history_id UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id      UUID         NOT NULL REFERENCES pos.products(product_id),
    old_price       NUMERIC(8,2) NOT NULL,
    new_price       NUMERIC(8,2) NOT NULL,
    changed_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    changed_by      UUID         REFERENCES hr.employees(employee_id)
);

CREATE TABLE pos.coupons (
    coupon_id       UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    code            VARCHAR(50)  NOT NULL UNIQUE,
    description     VARCHAR(200) NOT NULL,
    coupon_type     VARCHAR(30)  NOT NULL
                        CHECK (coupon_type IN ('percent_off', 'dollar_off', 'bogo', 'free_item')),
    discount_value  NUMERIC(8,2) NOT NULL,
    min_purchase    NUMERIC(8,2),
    department_id   UUID         REFERENCES pos.departments(department_id),
    product_id      UUID         REFERENCES pos.products(product_id),
    max_uses        INTEGER,
    uses_count      INTEGER      NOT NULL DEFAULT 0,
    valid_from      DATE         NOT NULL,
    valid_until     DATE         NOT NULL,
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE pos.combo_deals (
    deal_id             UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    name                VARCHAR(200) NOT NULL,
    description         VARCHAR(300),
    deal_type           VARCHAR(30)  NOT NULL
                            CHECK (deal_type IN ('x_for_price', 'bogo', 'percent_off_second', 'mix_and_match')),
    trigger_qty         INTEGER      NOT NULL DEFAULT 2,
    trigger_product_id  UUID         REFERENCES pos.products(product_id),
    trigger_department_id UUID       REFERENCES pos.departments(department_id),
    deal_price          NUMERIC(8,2) NOT NULL,
    valid_from          DATE         NOT NULL,
    valid_until         DATE         NOT NULL,
    is_active           BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- The customer / household master dimension. `pos.loyalty_members` is a
-- *card*: `pos.transactions.member_id` resolves to it or is NULL, and nothing
-- on either side carried a demographic or household attribute, so the marts a
-- grocery warehouse actually wants (RFM cohorts, basket affinity, segment
-- penetration, household-size vs basket size) had no conformed dimension to
-- join to.
--
-- The link is `loyalty_members.customer_id`, nullable and NOT unique: one
-- household may hold several cards (two adults, a card each) and a card-less
-- shopper belongs to no household at all. `household_size` is the household's
-- size, so it is legitimately larger than its card count — the children in it
-- never signed up. Populated by `models/customers.py`, which carries its own
-- `IF NOT EXISTS` copy of this DDL for a data dir generated before it (a
-- schema.sql change only reaches a fresh bootstrap).
--
-- Deliberately NOT stored here: loyalty-card count and first-signup date.
-- Both are a LEFT JOIN from `pos.loyalty_members`, and a stored copy would go
-- stale the moment a second card joined the household or a back-dated signup
-- landed out of order. Likewise there is no `pos.transactions.customer_id`:
-- denormalising the snowflake into the fact table would re-attribute every
-- anonymous shopper. The mart joins transactions -> loyalty_members ->
-- customers.
CREATE TABLE pos.customers (
    customer_id     UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    age_band        VARCHAR(20)  NOT NULL
                        CHECK (age_band IN ('under_25', '25_34', '35_44',
                                            '45_54', '55_64', '65_plus')),
    household_size  SMALLINT     NOT NULL CHECK (household_size BETWEEN 1 AND 12),
    segment         VARCHAR(30)  NOT NULL
                        CHECK (segment IN ('value_seeker', 'family_stock_up',
                                           'convenience', 'health_conscious',
                                           'premium_enthusiast', 'budget_constrained')),
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

CREATE TABLE pos.loyalty_members (
    member_id       UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    first_name      VARCHAR(100) NOT NULL,
    last_name       VARCHAR(100) NOT NULL,
    email           VARCHAR(255) NOT NULL UNIQUE,
    phone           VARCHAR(20),
    signup_date     DATE         NOT NULL,
    points_balance  INTEGER      NOT NULL DEFAULT 0,
    tier            VARCHAR(20)  NOT NULL DEFAULT 'bronze'
                        CHECK (tier IN ('bronze', 'silver', 'gold', 'platinum')),
    -- The household this card belongs to. NULL on a card created before this
    -- column existed and not yet picked up by the backfill; NULL for a
    -- walk-in shopper who never signed up.
    customer_id     UUID         REFERENCES pos.customers(customer_id),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE pos.transactions (
    transaction_id  UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
    location_id     UUID          NOT NULL REFERENCES hr.locations(location_id),
    employee_id     UUID          REFERENCES hr.employees(employee_id),
    member_id       UUID          REFERENCES pos.loyalty_members(member_id),
    transaction_dt  TIMESTAMPTZ   NOT NULL,
    subtotal        NUMERIC(10,2) NOT NULL,
    coupon_savings  NUMERIC(10,2) NOT NULL DEFAULT 0,
    deal_savings    NUMERIC(10,2) NOT NULL DEFAULT 0,
    tax             NUMERIC(10,2) NOT NULL,
    total           NUMERIC(10,2) NOT NULL,
    payment_method  VARCHAR(30)   NOT NULL
                        CHECK (payment_method IN ('cash', 'credit', 'debit', 'ebt', 'mobile_pay', 'loyalty_points')),
    scenario_tag    VARCHAR(50),
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

CREATE TABLE pos.transaction_items (
    item_id         UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_id  UUID          NOT NULL REFERENCES pos.transactions(transaction_id),
    product_id      UUID          NOT NULL REFERENCES pos.products(product_id),
    quantity        NUMERIC(8,3)  NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(8,2)  NOT NULL,
    discount        NUMERIC(8,2)  NOT NULL DEFAULT 0,
    coupon_id       UUID          REFERENCES pos.coupons(coupon_id),
    deal_id         UUID          REFERENCES pos.combo_deals(deal_id),
    line_total      NUMERIC(10,2) NOT NULL
);

-- ---------------------------------------------------------------------------
-- Timeclock Schema — employee time tracking
-- ---------------------------------------------------------------------------

CREATE TABLE timeclock.events (
    event_id        UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    employee_id     UUID         NOT NULL REFERENCES hr.employees(employee_id),
    location_id     UUID         NOT NULL REFERENCES hr.locations(location_id),
    event_type      VARCHAR(20)  NOT NULL
                        CHECK (event_type IN ('clock_in', 'clock_out', 'break_start', 'break_end')),
    event_dt        TIMESTAMPTZ  NOT NULL,
    notes           VARCHAR(200),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- Ordering Schema — store order requests to warehouse
-- ---------------------------------------------------------------------------

CREATE TABLE ordering.store_orders (
    order_id                UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    store_location_id       UUID         NOT NULL REFERENCES hr.locations(location_id),
    warehouse_location_id   UUID         NOT NULL REFERENCES hr.locations(location_id),
    created_by              UUID         REFERENCES hr.employees(employee_id),
    order_dt                TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    requested_delivery_dt   DATE,
    approved_by             UUID         REFERENCES hr.employees(employee_id),
    approved_dt             TIMESTAMPTZ,
    status                  VARCHAR(20)  NOT NULL DEFAULT 'pending'
                                CHECK (status IN ('pending','approved','picking','shipped','delivered','cancelled')),
    notes                   VARCHAR(300),
    created_at              TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE ordering.store_order_items (
    item_id             UUID    PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id            UUID    NOT NULL REFERENCES ordering.store_orders(order_id),
    product_id          UUID    NOT NULL REFERENCES pos.products(product_id),
    quantity_requested  INTEGER NOT NULL CHECK (quantity_requested > 0),
    quantity_approved   INTEGER,
    notes               VARCHAR(200)
);

-- ---------------------------------------------------------------------------
-- Fulfillment Schema — warehouse picks and packs orders
-- ---------------------------------------------------------------------------

CREATE TABLE fulfillment.orders (
    fulfillment_id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    store_order_id          UUID        NOT NULL REFERENCES ordering.store_orders(order_id),
    warehouse_location_id   UUID        NOT NULL REFERENCES hr.locations(location_id),
    assigned_to             UUID        REFERENCES hr.employees(employee_id),
    -- The warehouse lifecycle (t_5a408514): received -> packed -> shipped ->
    -- delivered, advanced by the fulfillment pass and the two transport events.
    -- 'pending', 'picking' and 'loaded' are what earlier images wrote and must
    -- keep loading; 'picked' is the spelling of the step between received and
    -- packed if a future model needs to pause there.
    --
    -- NAMED, not an inline unnamed CHECK: `schema.sql` reaches a first run
    -- only, so an existing data dir gets this through
    -- `standalone/migrations/003_fulfillment_lifecycle.sql`, which has to drop
    -- the auto-named `orders_status_check` and add this one. A stable name is
    -- what makes that migration idempotent.
    status                  VARCHAR(20) NOT NULL DEFAULT 'pending'
                                CONSTRAINT fulfillment_orders_status_lifecycle
                                CHECK (status IN ('pending','received','picked','picking',
                                                  'packed','loaded','shipped','delivered',
                                                  'cancelled')),
    started_at              TIMESTAMPTZ,
    completed_at            TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE fulfillment.items (
    item_id             UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    fulfillment_id      UUID        NOT NULL REFERENCES fulfillment.orders(fulfillment_id),
    product_id          UUID        NOT NULL REFERENCES pos.products(product_id),
    quantity_requested  INTEGER     NOT NULL,
    quantity_picked     INTEGER     NOT NULL DEFAULT 0,
    pick_status         VARCHAR(20) NOT NULL DEFAULT 'pending'
                            CHECK (pick_status IN ('pending','picked','short','cancelled'))
);

-- ---------------------------------------------------------------------------
-- Transport Schema — truck delivery tracking
-- ---------------------------------------------------------------------------

CREATE TABLE transport.trucks (
    truck_id            UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    license_plate       VARCHAR(20) NOT NULL UNIQUE,
    make                VARCHAR(50),
    model               VARCHAR(50),
    year                INTEGER,
    capacity_pallets    INTEGER     NOT NULL DEFAULT 24,
    is_active           BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE transport.loads (
    load_id                 UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    truck_id                UUID        NOT NULL REFERENCES transport.trucks(truck_id),
    driver_id               UUID        REFERENCES hr.employees(employee_id),
    warehouse_location_id   UUID        NOT NULL REFERENCES hr.locations(location_id),
    destination_location_id UUID        NOT NULL REFERENCES hr.locations(location_id),
    departed_at             TIMESTAMPTZ,
    arrived_at              TIMESTAMPTZ,
    status                  VARCHAR(20) NOT NULL DEFAULT 'loading'
                                CHECK (status IN ('loading','in_transit','delivered','cancelled')),
    distance_miles          NUMERIC(8,2),  -- haversine distance at dispatch time (verisim#13)
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE transport.load_items (
    item_id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    load_id             UUID NOT NULL REFERENCES transport.loads(load_id),
    fulfillment_id      UUID NOT NULL REFERENCES fulfillment.orders(fulfillment_id),
    store_order_id      UUID NOT NULL REFERENCES ordering.store_orders(order_id)
);

-- ---------------------------------------------------------------------------
-- Inventory Schema — stock management
-- ---------------------------------------------------------------------------

-- Vendors (t_57b1a1ab). Before this, a supplier was a free-text
-- supplier_name VARCHAR(200) stamped onto inv.products and inv.receipts: no row
-- to join to, so "how reliable is Nash Finch" and "which vendor keeps shorting
-- us" were unanswerable, and lead_time_days was a single static integer per
-- product rather than a distribution around a vendor's promise.
--
-- Declared BEFORE inv.products because that table now carries the FK.
--
-- fulfillment_model is the one field that decides the shape of the whole
-- inbound story:
--   'warehouse' — goods are palletised onto transport.loads and arrive as
--                 inv.receipts. This is what the generator models today.
--   'dsd'       — Direct Store Delivery: the vendor's own truck restocks the
--                 shelf. There is no pallet on our truck and no receiving
--                 dock, so a DSD line is delivered, not received: it gets a
--                 delivery event and a shorter lead time, but no
--                 inv.receipts row. See `delivery_schedules` below.
CREATE TABLE inv.suppliers (
    supplier_id        UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    supplier_name      VARCHAR(200) NOT NULL UNIQUE,
    supplier_code      VARCHAR(20)  NOT NULL UNIQUE,
    fulfillment_model  VARCHAR(20)  NOT NULL DEFAULT 'warehouse'
                          CHECK (fulfillment_model IN ('warehouse', 'dsd')),
    -- What the vendor PROMISES. lead_time_stddev_days is what makes the
    -- realised lead time vary: the generator draws around this mean per
    -- product per order rather than shipping inv.products.lead_time_days as a
    -- constant, so a vendor-performance mart can measure a vendor against its
    -- own promise instead of against a number it made up.
    lead_time_mean_days     NUMERIC(4,1) NOT NULL DEFAULT 2.0,
    lead_time_stddev_days   NUMERIC(4,1) NOT NULL DEFAULT 0.5,
    -- Share of units a short-ship is expected to fill at this vendor. The
    -- realised short rate is drawn around it (see
    -- models.suppliers.short_probability_for), so a "good" vendor is genuinely
    -- better than a bad one rather than every vendor shorting at 5%.
    short_ship_rate     NUMERIC(4,3) NOT NULL DEFAULT 0.05
                          CHECK (short_ship_rate >= 0 AND short_ship_rate <= 1),
    -- Whether a short-ship is credited to the vendor at all. A credit memo is a
    -- commercial event, not a physical return, so it belongs to the vendor's
    -- terms: a warehouse vendor with no returns agreement (produce vendors
    -- typically credit, dairy vendors typically do not) never produces one.
    credit_eligible    BOOLEAN      NOT NULL DEFAULT TRUE,
    -- Days the store has to submit a credit claim before it lapses.
    credit_window_days  SMALLINT     NOT NULL DEFAULT 14,
    -- Mean days from a credit memo to the vendor paying it, with its own
    -- spread — so inv.supplier_credit_memos.resolved_dt is a real distribution.
    credit_settle_mean_days  SMALLINT NOT NULL DEFAULT 10,
    credit_settle_stddev_days SMALLINT NOT NULL DEFAULT 4,
    is_active          BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    -- A zero spread would make the realised lead time a second static column,
    -- which is the defect this table exists to remove.
    CONSTRAINT supplier_lead_time_nonneg CHECK (
        lead_time_mean_days >= 0 AND lead_time_stddev_days >= 0
    ),
    CONSTRAINT supplier_credit_window_positive CHECK (credit_window_days > 0)
);

CREATE TABLE inv.supplier_delivery_schedules (
    schedule_id        UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    supplier_id        UUID        NOT NULL REFERENCES inv.suppliers(supplier_id),
    location_id        UUID        NOT NULL REFERENCES hr.locations(location_id),
    delivery_weekday   SMALLINT    NOT NULL
                           CHECK (delivery_weekday BETWEEN 0 AND 6),
    delivery_window_start TIME     NOT NULL,
    delivery_window_end   TIME     NOT NULL,
    is_active          BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (supplier_id, location_id, delivery_weekday)
);

CREATE TABLE inv.products (
    inv_product_id  UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id      UUID         NOT NULL REFERENCES pos.products(product_id) UNIQUE,
    reorder_point   INTEGER      NOT NULL DEFAULT 20,
    reorder_qty     INTEGER      NOT NULL DEFAULT 100,
    unit_of_measure VARCHAR(20)  NOT NULL DEFAULT 'each',
    -- First-class vendor reference (t_57b1a1ab). supplier_name is KEPT as the
    -- denormalised display string and is written from sup.supplier_name in the
    -- same statement, so every existing reader of the column keeps working and
    -- the two can never disagree; a new consumer should join supplier_id.
    supplier_id     UUID         REFERENCES inv.suppliers(supplier_id),
    supplier_name   VARCHAR(200),
    -- The per-product realised/planned lead time, as before. The vendor's
    -- promise (lead_time_mean_days) is the mean this is drawn around, so the
    -- two are comparable and a vendor-performance mart can measure slippage.
    lead_time_days  INTEGER      NOT NULL DEFAULT 2,
    -- When THIS product's current vendor was installed (t_b6a60132). The seed
    -- writes it only when it re-points `supplier_id`; a lead-time restatement
    -- rewrites `lead_time_days`/`updated_at` and leaves this alone. SEMA-14
    -- scopes to it: a short-ship records the vendor that failed, so only the
    -- short-ships written since their product's current assignment can agree
    -- with the vendor on disk now.
    supplier_assigned_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE inv.stock_levels (
    stock_id            UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id          UUID        NOT NULL REFERENCES pos.products(product_id),
    location_id         UUID        NOT NULL REFERENCES hr.locations(location_id),
    quantity_on_hand    INTEGER     NOT NULL DEFAULT 0 CHECK (quantity_on_hand >= 0),
    quantity_reserved   INTEGER     NOT NULL DEFAULT 0,
    expiry_date         DATE,
    last_updated        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (product_id, location_id)
);

CREATE TABLE inv.receipts (
    receipt_id      UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
    location_id     UUID          NOT NULL REFERENCES hr.locations(location_id),
    received_by     UUID          REFERENCES hr.employees(employee_id),
    received_dt     TIMESTAMPTZ   NOT NULL,
    -- First-class vendor reference (t_57b1a1ab); supplier_name is the
    -- denormalised display copy written in the same INSERT. NULL supplier_id
    -- means the receipt did not come from a known vendor — which, for a
    -- warehouse load carrying our own stock, is a legitimate state.
    supplier_id     UUID          REFERENCES inv.suppliers(supplier_id),
    supplier_name   VARCHAR(200),
    po_number       VARCHAR(50),
    load_id         UUID          REFERENCES transport.loads(load_id),
    total_cost      NUMERIC(12,2),
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

CREATE TABLE inv.receipt_items (
    receipt_item_id UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
    receipt_id      UUID          NOT NULL REFERENCES inv.receipts(receipt_id),
    product_id      UUID          NOT NULL REFERENCES pos.products(product_id),
    quantity        INTEGER       NOT NULL CHECK (quantity > 0),
    unit_cost       NUMERIC(8,4)  NOT NULL,
    line_total      NUMERIC(12,2) NOT NULL
);

-- ---------------------------------------------------------------------------
-- Control Schema — generator state and stats
-- ---------------------------------------------------------------------------

CREATE TABLE control.generator_state (
    state_id                SERIAL       PRIMARY KEY,
    is_running              BOOLEAN      NOT NULL DEFAULT FALSE,
    is_paused               BOOLEAN      NOT NULL DEFAULT FALSE,
    mode                    VARCHAR(20)  NOT NULL DEFAULT 'stopped'
                                CHECK (mode IN ('realtime', 'backfill', 'stopped')),
    active_scenario         VARCHAR(50)  NOT NULL DEFAULT 'normal',
    volume_multiplier       NUMERIC(5,2) NOT NULL DEFAULT 1.0,
    backfill_start_date     DATE,
    backfill_end_date       DATE,
    backfill_current_date   DATE,
    tick_interval_seconds   INTEGER      NOT NULL DEFAULT 30,
    last_tick_at            TIMESTAMPTZ,
    started_at              TIMESTAMPTZ,
    updated_at              TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- The retention contract (t_6bd8199e). A machine-readable statement of the one
-- number that orders this generator against delete-by-date retention on the
-- source DB: `backfill_window_days` is the oldest day a backfill will create, so
-- a retention window must be STRICTLY greater than it (`min_source_retention_days`
-- = window + 1: the delete cutoff is an instant and the floor is midnight, so an
-- equal window deletes the morning of the floor day the generator may still
-- write). data-lab's `airflow/dags/tools/apply_retention.py --target source`
-- reads this table and refuses a smaller window; see
-- grocery/generator/contract.py and grocery/generator/docs/retention_contract.md.
--
-- NOTHING is inserted here by schema.sql: the running generator upserts its
-- effective values on boot and whenever they change (the floor moves at
-- midnight), so these rows always describe the process actually writing this
-- database rather than what a checkout defaults to.
CREATE TABLE control.generator_contract (
    contract_key   TEXT        PRIMARY KEY,
    contract_value TEXT        NOT NULL,
    detail         TEXT,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE control.generation_stats (
    stat_id                         BIGSERIAL    PRIMARY KEY,
    recorded_at                     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    pos_transactions_generated      INTEGER      NOT NULL DEFAULT 0,
    timeclock_events_generated      INTEGER      NOT NULL DEFAULT 0,
    orders_generated                INTEGER      NOT NULL DEFAULT 0,
    scenario_tag                    VARCHAR(50),
    simulation_dt                   TIMESTAMPTZ,
    wall_clock_ms                   INTEGER
);

CREATE TABLE control.active_scenarios (
    scenario_id   UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    scenario_name VARCHAR(50)  NOT NULL UNIQUE,
    activated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE control.scenario_schedules (
    schedule_id   UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    scenario_name VARCHAR(50)  NOT NULL,
    start_date    DATE         NOT NULL,
    end_date      DATE         NOT NULL,
    label         VARCHAR(100),
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_scenario_schedules_dates ON control.scenario_schedules (start_date, end_date);

INSERT INTO control.generator_state (is_running, is_paused, mode)
VALUES (FALSE, FALSE, 'stopped');

-- ---------------------------------------------------------------------------
-- Indexes
-- ---------------------------------------------------------------------------

CREATE INDEX idx_pos_txn_dt           ON pos.transactions (transaction_dt);
CREATE INDEX idx_pos_txn_location     ON pos.transactions (location_id);
CREATE INDEX idx_pos_txn_member       ON pos.transactions (member_id);
CREATE INDEX idx_pos_items_txn        ON pos.transaction_items (transaction_id);
CREATE INDEX idx_pos_items_product    ON pos.transaction_items (product_id);
CREATE INDEX idx_pos_members_email    ON pos.loyalty_members (email);
CREATE INDEX idx_pos_members_customer  ON pos.loyalty_members (customer_id);
CREATE INDEX idx_pos_customers_segment ON pos.customers (segment, age_band);
CREATE INDEX idx_pos_products_dept    ON pos.products (department_id);
CREATE INDEX idx_pos_coupons_active   ON pos.coupons (is_active, valid_until);
CREATE INDEX idx_pos_deals_active     ON pos.combo_deals (is_active, valid_until);

CREATE INDEX idx_tc_events_emp        ON timeclock.events (employee_id, event_dt DESC);
CREATE INDEX idx_tc_events_loc        ON timeclock.events (location_id, event_dt DESC);

CREATE INDEX idx_ord_orders_store     ON ordering.store_orders (store_location_id, status);
CREATE INDEX idx_ord_orders_wh        ON ordering.store_orders (warehouse_location_id, status);
CREATE INDEX idx_ord_items_order      ON ordering.store_order_items (order_id);

CREATE INDEX idx_ful_orders_status    ON fulfillment.orders (status);
CREATE INDEX idx_ful_items_order      ON fulfillment.items (fulfillment_id);

CREATE INDEX idx_trn_loads_status     ON transport.loads (status);
CREATE INDEX idx_trn_loads_dest       ON transport.loads (destination_location_id, status);

CREATE INDEX idx_inv_stock_location   ON inv.stock_levels (location_id);
CREATE INDEX idx_inv_stock_product    ON inv.stock_levels (product_id);
CREATE INDEX idx_inv_receipts_dt      ON inv.receipts (received_dt);

-- ---------------------------------------------------------------------------
-- Phase 2: Shrinkage / perishables
-- ---------------------------------------------------------------------------
CREATE TABLE inv.shrinkage_events (
    shrinkage_id   UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id     UUID         NOT NULL REFERENCES pos.products(product_id),
    location_id    UUID         NOT NULL REFERENCES hr.locations(location_id),
    quantity       INTEGER      NOT NULL CHECK (quantity > 0),
    reason         VARCHAR(30)  NOT NULL
                       CHECK (reason IN ('expired','damaged','theft','spoilage','markdown_waste')),
    estimated_cost NUMERIC(10,2),
    recorded_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    recorded_by    UUID         REFERENCES hr.employees(employee_id)
);
CREATE INDEX idx_shrinkage_product  ON inv.shrinkage_events (product_id);
CREATE INDEX idx_shrinkage_location ON inv.shrinkage_events (location_id);
CREATE INDEX idx_shrinkage_date     ON inv.shrinkage_events (recorded_at);

-- ---------------------------------------------------------------------------
-- Phase 3: Weekly ads / promotions
-- ---------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS pricing;

CREATE TABLE pricing.weekly_ads (
    ad_id      UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    ad_name    VARCHAR(100) NOT NULL,
    start_date DATE         NOT NULL,
    end_date   DATE         NOT NULL,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE pricing.ad_items (
    ad_item_id     UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    ad_id          UUID         NOT NULL REFERENCES pricing.weekly_ads(ad_id),
    product_id     UUID         NOT NULL REFERENCES pos.products(product_id),
    promoted_price NUMERIC(8,2),
    discount_pct   NUMERIC(5,2),
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    UNIQUE(ad_id, product_id)
);
CREATE INDEX idx_ad_items_ad      ON pricing.ad_items (ad_id);
CREATE INDEX idx_ad_items_product ON pricing.ad_items (product_id);

-- ---------------------------------------------------------------------------
-- Phase 4: Labor scheduling
-- ---------------------------------------------------------------------------
CREATE TABLE hr.schedules (
    schedule_id    UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    location_id    UUID        NOT NULL REFERENCES hr.locations(location_id),
    employee_id    UUID        NOT NULL REFERENCES hr.employees(employee_id),
    scheduled_date DATE        NOT NULL,
    department     VARCHAR(50),
    shift_start    TIME        NOT NULL,
    shift_end      TIME        NOT NULL,
    status         VARCHAR(20) NOT NULL DEFAULT 'scheduled'
                               CHECK (status IN ('scheduled','confirmed','completed','no_show','called_out','adjusted')),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_schedules_date     ON hr.schedules (scheduled_date);
CREATE INDEX idx_schedules_employee ON hr.schedules (employee_id);
CREATE INDEX idx_schedules_location ON hr.schedules (location_id);

-- ---------------------------------------------------------------------------
-- Phase 5: Loyalty point transactions
-- ---------------------------------------------------------------------------
CREATE TABLE pos.loyalty_point_transactions (
    pt_id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    member_id       UUID        NOT NULL REFERENCES pos.loyalty_members(member_id),
    transaction_id  UUID        REFERENCES pos.transactions(transaction_id),
    points_earned   INTEGER     NOT NULL DEFAULT 0,
    points_redeemed INTEGER     NOT NULL DEFAULT 0,
    reason          VARCHAR(50) NOT NULL DEFAULT 'purchase'
                                CHECK (reason IN ('purchase','redemption','bonus','tier_upgrade','adjustment','expiry')),
    balance_after   INTEGER     NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_loyalty_pts_member ON pos.loyalty_point_transactions (member_id);
CREATE INDEX idx_loyalty_pts_txn    ON pos.loyalty_point_transactions (transaction_id);
CREATE INDEX idx_loyalty_pts_date   ON pos.loyalty_point_transactions (created_at);

-- ---------------------------------------------------------------------------
-- Phase 6: Customer returns & refunds (t_2382c671)
-- A return references the original transaction; refund amounts are prorated
-- from the transaction total so SUM(refunds) <= transactions.total always
-- holds (dbt reconcilable). is_restocked drives stock reintegration.
-- ---------------------------------------------------------------------------

CREATE TABLE pos.returns (
    return_id       UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_id  UUID         NOT NULL REFERENCES pos.transactions(transaction_id),
    location_id     UUID         NOT NULL REFERENCES hr.locations(location_id),
    member_id       UUID         REFERENCES pos.loyalty_members(member_id),
    return_dt       TIMESTAMPTZ  NOT NULL,
    reason          VARCHAR(30)  NOT NULL
                        CHECK (reason IN ('defective','wrong_item','changed_mind',
                                          'damaged_in_transit','price_found_lower','other')),
    refund_method   VARCHAR(20)  NOT NULL
                        CHECK (refund_method IN ('original_payment','cash','store_credit')),
    refund_amount   NUMERIC(10,2) NOT NULL CHECK (refund_amount >= 0),
    is_restocked    BOOLEAN      NOT NULL DEFAULT FALSE,
    scenario_tag    VARCHAR(50),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE pos.return_items (
    return_item_id      UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    return_id           UUID        NOT NULL REFERENCES pos.returns(return_id),
    transaction_item_id UUID        NOT NULL REFERENCES pos.transaction_items(item_id),
    product_id          UUID        NOT NULL REFERENCES pos.products(product_id),
    quantity            NUMERIC(8,3) NOT NULL CHECK (quantity > 0),
    refund_amount       NUMERIC(10,2) NOT NULL CHECK (refund_amount >= 0)
);

CREATE INDEX idx_returns_txn      ON pos.returns (transaction_id);
CREATE INDEX idx_returns_dt       ON pos.returns (return_dt);
CREATE INDEX idx_returns_location ON pos.returns (location_id, return_dt);
CREATE INDEX idx_return_items_ret ON pos.return_items (return_id);
CREATE INDEX idx_return_items_ti  ON pos.return_items (transaction_item_id);

-- ---------------------------------------------------------------------------
-- Phase 7: Online orders — e-commerce channel (pickup + delivery) (t_24fae529)
-- Mirrors a real online-order system as its own source schema: order header,
-- line items, and an append-only lifecycle event stream (placed→confirmed→
-- picking→ready/out_for_delivery→completed|no_show|cancelled).
-- ---------------------------------------------------------------------------

CREATE SCHEMA IF NOT EXISTS online;

CREATE TABLE online.orders (
    order_id            UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    order_number        BIGSERIAL    UNIQUE NOT NULL,
    location_id         UUID         NOT NULL REFERENCES hr.locations(location_id),
    member_id           UUID         REFERENCES pos.loyalty_members(member_id),
    placed_dt           TIMESTAMPTZ  NOT NULL,
    fulfillment_type    VARCHAR(20)  NOT NULL
                            CHECK (fulfillment_type IN ('pickup', 'delivery')),
    status              VARCHAR(30)  NOT NULL DEFAULT 'placed'
                            CHECK (status IN ('placed', 'confirmed', 'picking',
                                              'ready', 'out_for_delivery',
                                              'completed', 'no_show', 'cancelled')),
    subtotal            NUMERIC(10,2) NOT NULL,
    service_fee         NUMERIC(10,2) NOT NULL DEFAULT 0,
    tax                 NUMERIC(10,2) NOT NULL,
    total               NUMERIC(10,2) NOT NULL,
    payment_method      VARCHAR(20)  NOT NULL
                            CHECK (payment_method IN ('credit', 'debit', 'mobile_pay')),
    pickup_window_start TIMESTAMPTZ,
    pickup_window_end   TIMESTAMPTZ,
    promised_delivery_dt TIMESTAMPTZ,
    completed_dt        TIMESTAMPTZ,
    customer_count      SMALLINT,          -- party size for no-show realism
    scenario_tag        VARCHAR(50),
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    -- An order cannot be completed before it was placed (t_c9ea180f).
    -- `completed_dt` is the pass clock at the moment the lifecycle completed the
    -- order, so a completion earlier than `placed_dt` is not a simulation of
    -- anything: it is a pass whose clock was behind the row it advanced, and it
    -- poisons every downstream duration/SLA/on-time metric for that order (988
    -- such rows on dev, worst -20 h 46 m). The generator refuses to advance a
    -- row before its own clock (`models/online.advance_online_lifecycle`); this
    -- constraint is the tripwire for anything else that writes the column, and
    -- `standalone/migrations/004_online_order_clock.sql` carries it to a data
    -- dir that already exists (repairing its historical rows first).
    CONSTRAINT online_orders_completed_after_placed
        CHECK (completed_dt IS NULL OR completed_dt >= placed_dt)
);

CREATE TABLE online.order_items (
    item_id     UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id    UUID        NOT NULL REFERENCES online.orders(order_id),
    product_id  UUID        NOT NULL REFERENCES pos.products(product_id),
    quantity    NUMERIC(8,3) NOT NULL CHECK (quantity > 0),
    unit_price  NUMERIC(8,2) NOT NULL,
    line_total  NUMERIC(10,2) NOT NULL
);

CREATE TABLE online.order_events (
    event_id    UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id    UUID         NOT NULL REFERENCES online.orders(order_id),
    event_type  VARCHAR(30)  NOT NULL
                    CHECK (event_type IN ('placed', 'confirmed', 'picking_started',
                                          'ready_for_pickup', 'driver_assigned',
                                          'out_for_delivery', 'delivered',
                                          'picked_up', 'no_show', 'cancelled',
                                          'reminder_sent')),
    event_dt    TIMESTAMPTZ  NOT NULL,
    note        VARCHAR(200),
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_online_orders_placed   ON online.orders (placed_dt);
CREATE INDEX idx_online_orders_status   ON online.orders (status, fulfillment_type);
CREATE INDEX idx_online_orders_location ON online.orders (location_id, placed_dt);
CREATE INDEX idx_online_orders_member   ON online.orders (member_id);
CREATE INDEX idx_online_items_order     ON online.order_items (order_id);
CREATE INDEX idx_online_items_product   ON online.order_items (product_id);
CREATE INDEX idx_online_events_order    ON online.order_events (order_id, event_dt);

CREATE INDEX idx_hr_emp_location      ON hr.employees (location_id, status);
CREATE INDEX idx_control_stats        ON control.generation_stats (recorded_at DESC);

-- ---------------------------------------------------------------------------
-- Stockouts / lost sales (t_959cd040)
-- ---------------------------------------------------------------------------
-- One row per line a shopper asked for that the shelf could not cover. Before
-- this table a shortage was absorbed silently: depletion floored at
-- GREATEST(0, on_hand - qty) while the sale was written at FULL requested
-- quantity, so the feed showed revenue for items that were not on the shelf
-- and 16.8% of store-SKU rows sat pinned at zero with sales still running
-- against them (t_959cd040, measured on the dev DB).
--
-- The sale itself is now capped at what was on hand, so
-- pos.transaction_items.quantity is the quantity actually rung up and
-- lost_quantity is demand the store refused. lost_value is priced at the
-- price of record (the same unit_price the fulfilled line would have used),
-- which is what "lost sales" means for a safety-stock analyst.
--
-- Declared AFTER online.orders because a stockout references either a POS
-- transaction or an online order, and exactly one of the two.
CREATE TABLE inv.stockout_events (
    stockout_id        UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id         UUID         NOT NULL REFERENCES pos.products(product_id),
    location_id        UUID         NOT NULL REFERENCES hr.locations(location_id),
    channel            VARCHAR(10)  NOT NULL
                          CHECK (channel IN ('pos','online')),
    pos_transaction_id UUID         REFERENCES pos.transactions(transaction_id),
    online_order_id    UUID         REFERENCES online.orders(order_id),
    -- LINE grain parents (t_09e8b318), NULL when the line was NOT rung up.
    --
    -- The two parent columns above are BASKET grain and these are LINE grain,
    -- and until this card the table only had the basket one — so a row answered
    -- two different questions at once and the combination two dbt tests assert
    -- could not occur. Measured on CT107: of 84,665 parented POS stockouts,
    -- 83,280 carried `fulfilled_quantity = 0` while their basket held 1-14 other
    -- lines. That is not an orphan and not a "we sold zero units" bug — it is a
    -- shopper who bought everything except one out-of-stock product, and the
    -- basket parent says so. Only the line parent can say WHICH line was lost.
    --
    -- The two grains answer different questions, so both are kept:
    --   * basket parent set, line parent NULL -> a PARTIAL basket. The shopper
    --     bought the other lines; exactly one product was short. This is the
    --     row the missing column above made unrepresentable.
    --   * basket parent set, line parent set  -> the line itself was short and
    --     rung up at `fulfilled_quantity`; this FK is what ties the loss to the
    --     exact transaction_items / order_items row that carries that quantity.
    --   * no basket parent                   -> a true WALK-AWAY: every line was
    --     short, so the basket is unwritable and no sale exists to point at.
    --
    -- NULLING the basket parent instead (the other repair on the table) would
    -- collapse those three shapes into one and inflate
    -- `mart_lost_sales_safety_stock.walk_away_count` from 2,288 to ~85,568 on
    -- CT107 — a 37x overstatement of the strongest "you are under-ordering"
    -- signal in the mart, for shoppers who demonstrably did not walk away.
    --
    -- Reaches an EXISTING data dir through
    -- `standalone/migrations/007_stockout_line_grain.sql` — `schema.sql` is
    -- applied only on a first run.
    pos_transaction_item_id UUID     REFERENCES pos.transaction_items(item_id),
    online_order_item_id    UUID     REFERENCES online.order_items(item_id),
    requested_quantity NUMERIC(8,3) NOT NULL CHECK (requested_quantity > 0),
    fulfilled_quantity NUMERIC(8,3) NOT NULL CHECK (fulfilled_quantity >= 0),
    lost_quantity      NUMERIC(8,3) NOT NULL CHECK (lost_quantity > 0),
    unit_price         NUMERIC(8,2) NOT NULL,
    lost_value         NUMERIC(10,2) NOT NULL,
    event_dt           TIMESTAMPTZ  NOT NULL,
    scenario_tag       VARCHAR(50),
    created_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    -- Exactly one sale parent, or neither. A POS line and an online line are
    -- different sales, so both can never be set. Neither is legitimate and is
    -- NOT an oversight: when a shopper's whole basket was out of stock the
    -- model writes no sale row at all (pos.transaction_items carries
    -- CHECK (quantity > 0), so an empty basket is unwritable), yet the demand
    -- is still a lost sale worth recording. Those rows carry no parent, and the
    -- walk-away is exactly the signal a safety-stock analyst wants: the basket
    -- was abandoned because the shelf was empty.
    CONSTRAINT stockout_single_parent CHECK (
        NOT (pos_transaction_id IS NOT NULL AND online_order_id IS NOT NULL)
    ),
    -- Same rule one grain down: the two line parents are two different sales'
    -- lines, so both can never be set (t_09e8b318).
    CONSTRAINT stockout_single_line_parent CHECK (
        NOT (pos_transaction_item_id IS NOT NULL AND online_order_item_id IS NOT NULL)
    ),
    -- The line parent may only be set when the line it names was actually rung
    -- up, so its own basket must be named too. This is the invariant the two
    -- dbt tests were reaching for by assuming the basket parent was
    -- line-granular, stated where it can actually be enforced.
    --
    -- One constraint per channel: SQL cannot express "belongs to THAT
    -- transaction" in a CHECK, so `check_cross_schema_integrity`'s HARD-25b /
    -- HARD-26b finish the job — these two only catch the case where a line
    -- parent is named and NO basket is. The online half is not decoration:
    -- online is the larger population of the two shapes (22,233 rows at
    -- `fulfilled_quantity = 0` against 22,844 parented on CT107), so a POS-only
    -- guard would leave the bigger channel's rows unconstrained.
    CONSTRAINT stockout_line_parent_matches_basket CHECK (
        pos_transaction_item_id IS NULL
        OR pos_transaction_id IS NOT NULL
    ),
    CONSTRAINT stockout_online_line_parent_matches_basket CHECK (
        online_order_item_id IS NULL
        OR online_order_id IS NOT NULL
    ),
    -- The whole point of the table: the split must reconcile to the request.
    CONSTRAINT stockout_quantities_balance CHECK (
        lost_quantity = requested_quantity - fulfilled_quantity
    )
);

CREATE INDEX idx_stockout_location_product ON inv.stockout_events (location_id, product_id, event_dt);
CREATE INDEX idx_stockout_event_dt        ON inv.stockout_events (event_dt);
CREATE INDEX idx_stockout_product         ON inv.stockout_events (product_id, event_dt);
CREATE INDEX idx_stockout_pos_txn         ON inv.stockout_events (pos_transaction_id);
CREATE INDEX idx_stockout_online_order    ON inv.stockout_events (online_order_id);
-- The line-grain join a consumer makes to find "what did this exact rung-up
-- line lose", and the one data-lab's per-line test uses instead of the
-- (transaction, product) key that is not unique (t_09e8b318). Partial, because
-- a partial basket's line parent is NULL and that is the majority of rows.
CREATE INDEX idx_stockout_pos_item         ON inv.stockout_events (pos_transaction_item_id) WHERE pos_transaction_item_id IS NOT NULL;
CREATE INDEX idx_stockout_online_item      ON inv.stockout_events (online_order_item_id)    WHERE online_order_item_id    IS NOT NULL;

-- ---------------------------------------------------------------------------
-- Per-store-SKU daily demand ledger (t_959cd040)
-- ---------------------------------------------------------------------------
-- The replenishment input. `ordering.check_and_create_orders` used a seeded
-- reorder_qty that never moved, which was harmless while depletion floored at
-- zero and sales ran regardless of the shelf. Once a sale is capped at what is
-- on hand, a fixed reorder_qty against measured demand is what would let a
-- fast SKU sit at zero forever — the sim would degenerate into an empty shop.
-- So the generator records what was ASKED FOR, every tick, accumulated per
-- store-SKU-day:
--
--   requested_units = what shoppers wanted (POS + online)
--   fulfilled_units = what the shelves could cover
--   lost_units      = the difference; the per-tick detail is inv.stockout_events
--   lost_value      = those units priced at the price of record
--
-- One row per (location, product, day), upserted by the tick, so ordering can
-- size a reorder off real demand: lead-time demand plus the configured safety
-- fraction (inventory.restock_threshold_pct), which is what makes the seeded
-- reorder_point/reorder_qty tunable rather than decorative.
CREATE TABLE inv.sku_demand_daily (
    location_id     UUID         NOT NULL REFERENCES hr.locations(location_id),
    product_id      UUID         NOT NULL REFERENCES pos.products(product_id),
    demand_date     DATE         NOT NULL,
    requested_units NUMERIC(12,3) NOT NULL DEFAULT 0,
    fulfilled_units NUMERIC(12,3) NOT NULL DEFAULT 0,
    lost_units      NUMERIC(12,3) NOT NULL DEFAULT 0,
    lost_value      NUMERIC(14,2) NOT NULL DEFAULT 0,
    line_count      INTEGER      NOT NULL DEFAULT 0,
    last_updated    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (location_id, product_id, demand_date),
    -- The ledger must reconcile: you cannot lose more than was asked for.
    CONSTRAINT sku_demand_quantities_balance CHECK (
        requested_units >= fulfilled_units
        AND lost_units = requested_units - fulfilled_units
    ),
    CONSTRAINT sku_demand_nonneg CHECK (
        requested_units >= 0 AND fulfilled_units >= 0 AND lost_units >= 0
    )
);

CREATE INDEX idx_sku_demand_date     ON inv.sku_demand_daily (demand_date);
CREATE INDEX idx_sku_demand_product  ON inv.sku_demand_daily (product_id, demand_date);

-- ---------------------------------------------------------------------------
-- Synthetic weather — the continuous external covariate (t_2ab1fb0a)
-- ---------------------------------------------------------------------------
-- Before this table weather reached the simulation only when a human switched
-- the `severe_weather` scenario on (`scenario_engine`, the manual-only branch
-- at lines 209-211); the automatic calendar covered holidays alone. So grocery
-- demand had no weather covariate a forecasting model could regress on —
-- only a scenario_tag that was either `normal` or `severe_weather`.
--
-- ONE ROW PER STORE PER DAY, and the day's weather is a PURE FUNCTION of
-- (location, date, config) — `models/weather.py`. That purity is the same
-- requirement that made `main.daily_volume_target()` a pure function of the
-- date: the backfill replays a day an hour at a time and realtime writes it
-- 2880 times a day, so a series that redrew per call would give one date
-- different weather depending on who wrote it, and a re-seeded backfill would
-- not reproduce the series it replaced.
--
-- The series is SYNTHETIC on purpose (generator ADR: stdlib + psycopg2 +
-- pyyaml, no third-party weather client): a seasonal cosine in temperature
-- scaled by latitude, seeded synoptic fronts shared across a region, and a
-- per-store local deviation.
--
-- `demand_modifier` / `attendance_modifier` are persisted WITH the row rather
-- than recomputed at read time, so the number that scales a tick is the number
-- a downstream analyst joins on. The tick reads the row back
-- (`weather.day_effect`), it does not re-derive it.
--
-- The two loss terms in the demand law are DERIVED from the `severe_weather`
-- scenario constants (`weather.modifiers_for`), so a full-severity day
-- reproduces exactly `scenarios.severe_weather.volume_multiplier` (0.7) and
-- `attendance_modifier` (0.75). A second, independently tuned set of weather
-- coefficients would let the automatic path and the manual scenario disagree
-- about what a total storm does to the shop — the two-sources-of-truth defect
-- in a new costume.
--
-- Declared last: it references hr.locations, and nothing references it.
CREATE SCHEMA IF NOT EXISTS weather;

CREATE TABLE weather.daily (
    location_id         UUID         NOT NULL REFERENCES hr.locations(location_id),
    weather_date        DATE         NOT NULL,
    temp_high_f         NUMERIC(5,1) NOT NULL,
    temp_low_f          NUMERIC(5,1) NOT NULL,
    precipitation_in    NUMERIC(5,2) NOT NULL CHECK (precipitation_in >= 0),
    cloud_cover_pct     NUMERIC(5,1) NOT NULL CHECK (cloud_cover_pct BETWEEN 0 AND 100),
    severity_index      NUMERIC(5,3) NOT NULL CHECK (severity_index >= 0 AND severity_index <= 1),
    is_severe           BOOLEAN      NOT NULL,
    condition_code      VARCHAR(20)  NOT NULL
                           CHECK (condition_code IN ('clear', 'cloudy', 'rain',
                                                     'snow', 'severe_storm')),
    demand_modifier     NUMERIC(7,4) NOT NULL CHECK (demand_modifier > 0),
    attendance_modifier NUMERIC(7,4) NOT NULL CHECK (attendance_modifier > 0
                                                     AND attendance_modifier <= 1),
    -- The seed that produced this row. Persisted so an analyst can re-derive
    -- the series (and prove it is reproducible) without the generator's code.
    seed_key            VARCHAR(120) NOT NULL,
    created_at          TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (location_id, weather_date),
    -- A day's low cannot sit above its high, whatever the generator drew.
    CONSTRAINT weather_temp_ordering CHECK (temp_low_f <= temp_high_f)
);

CREATE INDEX idx_weather_date     ON weather.daily (weather_date);
CREATE INDEX idx_weather_location ON weather.daily (location_id, weather_date);

-- ---------------------------------------------------------------------------
-- Inbound short-ships and the credit-memo lifecycle (t_57b1a1ab)
-- ---------------------------------------------------------------------------
-- The generator already recorded a short-pick: `fulfillment.items` carries
-- `pick_status = 'short'` with `quantity_picked < quantity_requested`, and
-- `transport.receive_delivered_loads` simply EXCLUDED those lines from the
-- receipt (`WHERE fi.pick_status = 'picked'`). So a warehouse that could not
-- fill a line was invisible — the store's shelf came up short with no
-- shortage record, no vendor blamed, and no money recovered. The chain closed
-- ordering → fulfillment → transport → receipt but stopped one step short of
-- the vendor relationship.
--
-- This is that step, in two tables:
--
--   inv.short_ship_events     — what the vendor did NOT send, at the moment the
--                               line was found short. Creditable or not.
--   inv.supplier_credit_memos — the commercial claim: which vendor, how many
--                               units, at what cost, submitted inside the claim
--                               window or not, and whether it has been paid.
--
-- A credit memo is worth its own lifecycle rather than a boolean because a
-- vendor-performance mart needs to measure exactly what a procurement analyst
-- asks about: fill rate, dollars credited per vendor, and DAYS TO PAY. A memo
-- that never resolves is a real finding (the vendor is not paying), so
-- `resolved_dt IS NULL` is a legitimate state, not a defect — see the CHECK.
--
-- Declared AFTER fulfillment.items because a RECEIVING short event references
-- the pick that was short, and the memo references the short event.
--
-- THE TWO FULFILLMENT COLUMNS ARE NULLABLE ON PURPOSE (t_d74d67a3). A shortfall
-- has two detection shapes and only one of them has a fulfillment behind it:
--
--   detected_source = 'receiving'     found at OUR dock on one of our loads.
--                                     There IS a fulfillment line and order;
--                                     both columns are NOT NULL.
--   detected_source = 'dsd_delivery'  found on the shelf after the vendor's own
--                                     truck left. There is no pallet on our
--                                     transport.loads and no fulfillment.orders
--                                     row anywhere behind it, so both columns
--                                     are NULL — the honest value.
--
-- A DSD short used to write fabricated `00000000-0000-0000-0000-<random>`
-- uuids here, which is why the path could never insert (the FKs rejected them)
-- and was dead code on every seed. `short_ship_requires_its_parents` below is
-- what keeps the two shapes from being confused: a row claims which shape it is
-- via `detected_source`, and the CHECK makes that claim true.
CREATE TABLE inv.short_ship_events (
    short_ship_id        UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    -- NULL for a DSD short; NOT NULL for a receiving one (see the CHECK).
    fulfillment_item_id  UUID         REFERENCES fulfillment.items(item_id),
    fulfillment_id       UUID         REFERENCES fulfillment.orders(fulfillment_id),
    supplier_id          UUID         NOT NULL REFERENCES inv.suppliers(supplier_id),
    product_id           UUID         NOT NULL REFERENCES pos.products(product_id),
    -- The store the shortfall hits. For a DSD vendor this is the store the
    -- vendor restocked directly; for a warehouse vendor it is the load's
    -- destination.
    location_id          UUID         NOT NULL REFERENCES hr.locations(location_id),
    -- DSD vendors deliver to the shelf and are credited on the spot; a
    -- warehouse vendor's short-ship is discovered at the receiving dock.
    detected_source      VARCHAR(20)  NOT NULL
                            CHECK (detected_source IN ('receiving', 'dsd_delivery')),
    quantity_requested   NUMERIC(8,3) NOT NULL CHECK (quantity_requested > 0),
    quantity_picked      NUMERIC(8,3) NOT NULL CHECK (quantity_picked >= 0),
    quantity_short       NUMERIC(8,3) NOT NULL CHECK (quantity_short > 0),
    unit_cost            NUMERIC(8,4) NOT NULL,
    short_value          NUMERIC(12,2) NOT NULL,
    -- The vendor promised this many days; this is what it took. Recorded per
    -- event because inv.products.lead_time_days is a static per-product
    -- integer: the promise and the slippage are only comparable when the
    -- realised figure lands in an event row.
    promised_lead_time_days  INTEGER   NOT NULL,
    realized_lead_time_days  INTEGER   NOT NULL,
    is_creditable        BOOLEAN      NOT NULL,
    event_dt             TIMESTAMPTZ  NOT NULL,
    scenario_tag         VARCHAR(50),
    created_at           TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT short_ship_quantities_balance CHECK (
        quantity_short = quantity_requested - quantity_picked
    ),
    CONSTRAINT short_ship_within_request CHECK (
        quantity_picked <= quantity_requested
    ),
    -- A credit can only be claimed on an actual shortfall, and only if the
    -- vendor's terms allow it. Both are CHECKs rather than application logic
    -- because this is the invariant a mart would otherwise silently violate.
    CONSTRAINT short_ship_creditable_requires_short CHECK (
        NOT is_creditable OR quantity_short > 0
    ),
    -- The parents a shortfall has depends on HOW it was detected, and the two
    -- shapes are mutually exclusive. Written as a CHECK rather than two
    -- nullable columns nothing reconciles, so a receiving short can never lose
    -- its fulfillment (a mart joining it would silently drop the row) and a DSD
    -- short can never claim a fulfillment that does not exist (the fabricated
    -- uuids this card removed).
    CONSTRAINT short_ship_requires_its_parents CHECK (
        (detected_source = 'receiving'
         AND fulfillment_item_id IS NOT NULL
         AND fulfillment_id IS NOT NULL)
        OR
        (detected_source = 'dsd_delivery'
         AND fulfillment_item_id IS NULL
         AND fulfillment_id IS NULL)
    )
);

CREATE TABLE inv.supplier_credit_memos (
    credit_memo_id      UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    credit_memo_number  VARCHAR(50)  NOT NULL UNIQUE,
    short_ship_id       UUID         NOT NULL UNIQUE REFERENCES inv.short_ship_events(short_ship_id),
    supplier_id         UUID         NOT NULL REFERENCES inv.suppliers(supplier_id),
    product_id          UUID         NOT NULL REFERENCES pos.products(product_id),
    location_id         UUID         NOT NULL REFERENCES hr.locations(location_id),
    credit_quantity     NUMERIC(8,3) NOT NULL CHECK (credit_quantity > 0),
    unit_cost           NUMERIC(8,4) NOT NULL,
    credit_amount       NUMERIC(12,2) NOT NULL CHECK (credit_amount >= 0),
    -- Why the vendor shorted. The reason mix is what makes a vendor
    -- recoverable: a `warehouse_shortage` is the vendor's problem and usually
    -- credited; a `quality_reject` is ours and usually written off.
    short_reason        VARCHAR(30)  NOT NULL
                          CHECK (short_reason IN ('warehouse_shortage','out_of_stock',
                                                  'quality_reject','weather_carrier_delay',
                                                  'delivery_missed')),
    memo_status         VARCHAR(20)  NOT NULL DEFAULT 'open'
                          CHECK (memo_status IN ('open','submitted','paid','rejected',
                                                 'expired','written_off')),
    -- Claim deadline, set from the supplier's credit_window_days. A memo past
    -- it cannot be submitted — it expires, and that is the accounting reality
    -- the mart is meant to surface, so the column exists rather than being
    -- resolved away at write time.
    claim_deadline      DATE         NOT NULL,
    submitted_dt        TIMESTAMPTZ,
    resolved_dt         TIMESTAMPTZ,
    resolved_by         VARCHAR(40),
    rejection_reason    VARCHAR(200),
    scenario_tag        VARCHAR(50),
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT credit_submitted_requires_dt CHECK (
        memo_status <> 'submitted' OR submitted_dt IS NOT NULL
    ),
    CONSTRAINT credit_resolved_requires_dt CHECK (
        memo_status NOT IN ('paid', 'rejected') OR resolved_dt IS NOT NULL
    ),
    CONSTRAINT credit_claim_before_deadline CHECK (
        submitted_dt IS NULL OR submitted_dt::date <= claim_deadline
    ),
    -- An expired or written-off memo is settled by NOT paying; those two must
    -- not also claim to have been resolved by the vendor.
    CONSTRAINT credit_terminal_has_no_vendor_resolution CHECK (
        memo_status NOT IN ('expired', 'written_off')
        OR (submitted_dt IS NULL AND resolved_dt IS NULL)
    ),
    -- A rejected claim must say WHY. `rejection_reason` is the only explanation
    -- the analyst deciding whether to escalate ever gets, and the generator used
    -- to reject `warehouse_shortage` / `out_of_stock` / `weather_carrier_delay`
    -- claims with a NULL one — half of every rejection on a 30-day seed
    -- (t_ec78f608). Blank text is as useless as NULL, so both are refused.
    CONSTRAINT credit_rejected_requires_reason CHECK (
        memo_status <> 'rejected'
        OR (rejection_reason IS NOT NULL AND btrim(rejection_reason) <> '')
    )
);

CREATE INDEX idx_suppliers_active            ON inv.suppliers (is_active);
CREATE INDEX idx_suppliers_model             ON inv.suppliers (fulfillment_model);
CREATE INDEX idx_supplier_schedules_location ON inv.supplier_delivery_schedules (location_id, delivery_weekday);
CREATE INDEX idx_supplier_schedules_supplier ON inv.supplier_delivery_schedules (supplier_id);

CREATE INDEX idx_inv_products_supplier       ON inv.products (supplier_id);
CREATE INDEX idx_inv_receipts_supplier       ON inv.receipts (supplier_id);

CREATE INDEX idx_short_ship_supplier         ON inv.short_ship_events (supplier_id, event_dt);
CREATE INDEX idx_short_ship_product          ON inv.short_ship_events (product_id, event_dt);
CREATE INDEX idx_short_ship_location         ON inv.short_ship_events (location_id, event_dt);
CREATE INDEX idx_short_ship_event_dt         ON inv.short_ship_events (event_dt);
CREATE INDEX idx_short_ship_fulfillment      ON inv.short_ship_events (fulfillment_id);

CREATE INDEX idx_credit_memo_supplier        ON inv.supplier_credit_memos (supplier_id, created_at);
CREATE INDEX idx_credit_memo_status          ON inv.supplier_credit_memos (memo_status);
CREATE INDEX idx_credit_memo_product         ON inv.supplier_credit_memos (product_id, created_at);
CREATE INDEX idx_credit_memo_location        ON inv.supplier_credit_memos (location_id, created_at);
CREATE INDEX idx_credit_memo_deadline        ON inv.supplier_credit_memos (claim_deadline);
CREATE INDEX idx_credit_memo_short_ship      ON inv.supplier_credit_memos (short_ship_id);

-- ---------------------------------------------------------------------------
-- Direct Store Delivery (t_57b1a1ab)
-- ---------------------------------------------------------------------------
-- A DSD vendor brings its own truck to the store. There is no pallet on one of
-- our transport.loads and no receiving dock, so the inbound leg of the chain
-- looks different: it is a DELIVERY, and there is no inv.receipts row behind
-- it. Modelling it as a receipt would double-count the goods (once on our
-- truck, once on the vendor's), and leaving it out would leave produce and deli
-- — the perishable half of the catalogue — arriving by a mechanism no table
-- describes.
--
-- The short-ship path for a DSD line therefore reads detected_source =
-- 'dsd_delivery' rather than 'receiving', and credits on the spot.
CREATE TABLE inv.dsd_deliveries (
    dsd_delivery_id  UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    schedule_id      UUID         NOT NULL REFERENCES inv.supplier_delivery_schedules(schedule_id),
    supplier_id      UUID         NOT NULL REFERENCES inv.suppliers(supplier_id),
    location_id      UUID         NOT NULL REFERENCES hr.locations(location_id),
    delivery_date    DATE         NOT NULL,
    delivered_at     TIMESTAMPTZ  NOT NULL,
    scheduled_window TIME,
    total_units      NUMERIC(12,3) NOT NULL DEFAULT 0,
    total_value      NUMERIC(14,2) NOT NULL DEFAULT 0,
    line_count       INTEGER      NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE inv.dsd_delivery_items (
    dsd_item_id      UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    dsd_delivery_id  UUID         NOT NULL REFERENCES inv.dsd_deliveries(dsd_delivery_id),
    product_id       UUID         NOT NULL REFERENCES pos.products(product_id),
    quantity_delivered NUMERIC(8,3) NOT NULL CHECK (quantity_delivered >= 0),
    unit_cost        NUMERIC(8,4) NOT NULL,
    line_total       NUMERIC(12,2) NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    UNIQUE (dsd_delivery_id, product_id)
);

CREATE INDEX idx_dsd_deliveries_supplier ON inv.dsd_deliveries (supplier_id, delivery_date);
CREATE INDEX idx_dsd_deliveries_location ON inv.dsd_deliveries (location_id, delivery_date);
CREATE INDEX idx_dsd_deliveries_date     ON inv.dsd_deliveries (delivery_date);
CREATE INDEX idx_dsd_delivery_items_prod ON inv.dsd_delivery_items (product_id);

-- ---------------------------------------------------------------------------
-- The published source-side loyalty re-derive (t_fc63e4f3)
-- ---------------------------------------------------------------------------
-- `pos.loyalty_point_transactions.balance_after` (HARD-42) and
-- `pos.loyalty_members.points_balance` (HARD-43) are DERIVED from a member's
-- whole chain. Only the generator's own batch writer re-derives them, and only
-- for the members a batch wrote — so an EXTERNAL delete of a ledger row (the
-- source-side retention prune) left a permanent, constant drift that no
-- pairwise assertion can see: the survivors are a legitimate PREFIX.
--
-- This function is the missing entry point. A caller that deletes ledger rows
-- calls `SELECT pos.rechain_loyalty_ledger(ARRAY[<member ids>]::uuid[])` for
-- the members it touched, and both derived columns are re-derived from the rows
-- that remain; `control.generator_contract.source_delete_requires_rederive`
-- publishes that requirement. See `docs/retention_contract.md` and
-- `standalone/migrations/009_loyalty_rechain.sql`.
--
-- FRESH BOOTSTRAPS ONLY, by design: `schema.sql` never reaches an existing data
-- dir, which is why the same body ships again as
-- `standalone/migrations/009_loyalty_rechain.sql` (every boot, as `postgres`)
-- and as `LOYALTY_RECHAIN_DDL` + `ensure_loyalty_rechain_function` in
-- `models/pos.py` (a dev-stack volume that predates this card). The three
-- bodies are compared by `tests/test_loyalty_rechain.py`.

CREATE OR REPLACE FUNCTION pos.rechain_loyalty_ledger(member_ids uuid[] DEFAULT NULL)
RETURNS TABLE (rows_rechained integer, redemptions_reduced integer, members_rebalanced integer)
LANGUAGE plpgsql
AS $rechain$
DECLARE
    v_rows    integer := 0;
    v_reduced integer := 0;
    v_members integer := 0;
BEGIN
    -- The chain of every SURVIVING row, from zero, in the ledger's one
    -- canonical order. Closed form of the row-by-row walk in
    -- `settle_loyalty_ledger` / `fix_loyalty_balance_after_source.sql`:
    --     b_i = s_i + GREATEST(0, MAX over j<=i of (earned_j - s_j))
    -- with `s` the running sum of nets and `base` 0 (a re-derive from the rows
    -- that remain). A redemption the chain cannot fund is cut back to what it
    -- can, exactly as `_clamp_unfundable_redemptions` does.
    WITH scoped AS (
        SELECT lpt.pt_id,
               lpt.member_id,
               COALESCE(t.transaction_dt, TIMESTAMPTZ '-infinity') AS instant,
               lpt.points_earned AS earned,
               lpt.points_redeemed AS redeemed,
               lpt.points_earned - lpt.points_redeemed AS net
        FROM pos.loyalty_point_transactions lpt
        LEFT JOIN pos.transactions t ON t.transaction_id = lpt.transaction_id
        WHERE member_ids IS NULL
           OR lpt.member_id = ANY(member_ids)
    ), cum AS (
        SELECT scoped.*,
               SUM(net) OVER w AS running
        FROM scoped
        WINDOW w AS (PARTITION BY member_id ORDER BY instant, pt_id
                     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    ), walk AS (
        SELECT cum.*,
               running + GREATEST(0, MAX(earned - running) OVER w) AS balance_after
        FROM cum
        WINDOW w AS (PARTITION BY member_id ORDER BY instant, pt_id
                     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
    ), fixed AS (
        SELECT walk.*,
               CASE WHEN redeemed = 0 THEN 0
                    ELSE earned + LAG(balance_after, 1, 0) OVER w - balance_after
               END AS redeemed_after
        FROM walk
        WINDOW w AS (PARTITION BY member_id ORDER BY instant, pt_id)
    ), updated AS (
        UPDATE pos.loyalty_point_transactions lpt
        SET balance_after   = fixed.balance_after,
            points_redeemed = fixed.redeemed_after
        FROM fixed
        WHERE lpt.pt_id = fixed.pt_id
          AND (lpt.balance_after <> fixed.balance_after
               OR lpt.points_redeemed <> fixed.redeemed_after)
        RETURNING (fixed.redeemed <> fixed.redeemed_after) AS clamped
    )
    SELECT count(*)::integer,
           (count(*) FILTER (WHERE clamped))::integer
    INTO v_rows, v_reduced
    FROM updated;

    -- `points_balance` is DERIVED, not state: the member's ledger total, 0 when
    -- no row remains. Driven from `pos.loyalty_members` (LEFT JOIN,
    -- COALESCE(..., 0)) so a member whose rows were ALL deleted is zeroed
    -- rather than skipped — the population bug
    -- `fix_loyalty_balance_after_source.sql` step 2 had to be taught. `tier` is
    -- deliberately untouched: a delete can only LOWER a balance and the
    -- generator's tier rule is raise-only (`_raise_tier`).
    WITH totals AS (
        SELECT m.member_id,
               COALESCE(SUM(l.points_earned - l.points_redeemed)::integer, 0) AS total
        FROM pos.loyalty_members m
        LEFT JOIN pos.loyalty_point_transactions l ON l.member_id = m.member_id
        WHERE member_ids IS NULL
           OR m.member_id = ANY(member_ids)
        GROUP BY m.member_id
    ), updated AS (
        UPDATE pos.loyalty_members m
        SET points_balance = totals.total,
            updated_at     = NOW()
        FROM totals
        WHERE m.member_id = totals.member_id
          AND m.points_balance <> totals.total
        RETURNING m.member_id
    )
    SELECT count(*)::integer INTO v_members FROM updated;

    rows_rechained      := v_rows;
    redemptions_reduced := v_reduced;
    members_rebalanced  := v_members;
    RETURN NEXT;
    RETURN;
END;
$rechain$;

