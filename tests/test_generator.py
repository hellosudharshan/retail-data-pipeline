from datetime import date

from pipeline import generator

DAY = date(2026, 11, 30)


def test_same_day_gives_same_data():
    a, b = generator.orders(DAY), generator.orders(DAY)
    assert a.equals(b)


def test_reference_tables():
    assert len(generator.stores()) == 5
    products = generator.products()
    assert products.product_id.is_unique and (products.unit_price > 0).all()


def test_orders_contain_the_planned_data_problems():
    orders = generator.orders(DAY)
    assert orders.duplicated().sum() > 0  # duplicate rows
    assert (orders.order_ts.dt.date < DAY).sum() > 0  # late-arriving lines
    assert orders.customer_id.isna().sum() > 0  # guest checkouts
    assert orders.store_id.isna().sum() + orders.quantity.isna().sum() > 0  # bad rows
    assert (orders.order_ts.dt.date >= date(2026, 11, 27)).all()  # at most 3 days late


def test_customers_change_address_over_time():
    before, after = generator.customers(date(2026, 11, 29)), generator.customers(DAY)
    assert len(before) == len(after) == generator.N_CUSTOMERS
    merged = before.merge(after, on="customer_id")
    moved = merged[merged.address_x != merged.address_y]
    assert len(moved) > 0
    assert (moved.updated_at_y.dt.date == DAY).all()  # the change is stamped with its date
