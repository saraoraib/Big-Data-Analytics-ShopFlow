"""ShopFlow dashboard - the store owner's live view.

    streamlit run dashboard/app.py

Reads everything from MongoDB. The sidebar ("Store remote") changes what the running system does:
traffic speed and pause (read by the producer), a flash sale (the producer injects events),
and the alert limits. The "How it works" tab shows the sketches and the pipeline's speed. Styles are in style.css.
"""
import html
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import altair as alt
import numpy as np
import pandas as pd
import streamlit as st
from pymongo import MongoClient

sys.path.insert(0, str(Path(__file__).parent))
import cms  # noqa: E402

MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "shopflow"
REFRESH = "3s"
MIN_BASE_WINDOWS = 3          # history needed before trending alerts are trusted
TRAFFIC = {"Quiet": 100, "Normal": 300, "Busy": 1000, "Rush hour": 3000}

# Palette: retail signage. Views blue -> cart yellow -> bought green; red = money not collected.
INK, PAPER, MUTED, LINE = "#1D2A44", "#F6F8FC", "#5B6780", "#DDE3EE"
BLUE, YELLOW, GREEN, CORAL = "#4C7DF0", "#FFC83D", "#1FA38A", "#F2545B"

st.set_page_config(page_title="ShopFlow", page_icon="🏷️", layout="wide")
st.markdown(f"<style>{(Path(__file__).parent / 'style.css').read_text()}</style>", unsafe_allow_html=True)



# =====================================================================================
# Data helpers
# =====================================================================================
@st.cache_resource
def get_db():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)[DB_NAME]


db = get_db()


def utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def current_window_end():
    """End of the window that covers the last 5 minutes.

    Windows are 5 minutes long and start every minute, so an event at 14:03:20 belongs to the windows
    ending 14:04, 14:05, 14:06, 14:07 and 14:08. The window ending at the NEXT full minute (14:04 here,
    covering 13:59-14:04) is the only one that holds a full 5 minutes up to now; the windows ending
    later exist too but hold only the last 1-4 minutes, so they would understate every count.
    Falls back to the newest window at or before that time if the stream is behind."""
    target = utcnow().replace(second=0, microsecond=0) + timedelta(minutes=1)
    doc = db.product_windows.find_one({"window_end": {"$lte": target}}, {"window_end": 1},
                                      sort=[("window_end", -1)])
    return doc["window_end"] if doc else None


def product_info(ids):
    docs = db.products.find({"_id": {"$in": [int(i) for i in ids]}},
                            {"brand": 1, "category_code": 1, "price": 1})
    return {d["_id"]: d for d in docs}


def nice_name(p: dict | None, pid) -> tuple[str, str]:
    """('Samsung smartphone', '#1004648 · $250') - readable product name for the owner."""
    if not p:
        return f"Product {pid}", f"#{pid}"
    brand = p.get("brand") or "unknown"
    brand = "No brand" if brand == "unknown" else (brand.upper() if len(brand) <= 3 else brand.title())
    cat = (p.get("category_code") or "unknown").split(".")[-1].replace("_", " ")
    cat = "" if cat == "unknown" else cat
    price = p.get("price")
    return f"{brand} {cat}".strip(), f"#{pid}" + (f", ${price:,.0f}" if price else "")


def esc(s) -> str:
    return html.escape(str(s))


def active_flash():
    fs = db.control.find_one({"_id": "flash_sale"}) or {}
    return fs if fs.get("active") and fs.get("until") and fs["until"] > utcnow() else None


# =====================================================================================
# Sidebar: the store remote
# =====================================================================================
ctrl = db.control.find_one({"_id": "producer"}) or {"rate": 300, "paused": False}

with st.sidebar:
    st.markdown("## Store remote")
    st.markdown('<p class="remote-note">Changes reach the live store within a second.</p>', unsafe_allow_html=True)

    def set_traffic():
        choice = st.session_state.traffic
        if choice:
            db.control.update_one({"_id": "producer"}, {"$set": {"rate": TRAFFIC[choice]}}, upsert=True)


    rate_now = int(ctrl.get("rate", 300))
    current = next((k for k, v in TRAFFIC.items() if v == rate_now), None)
    st.segmented_control("Visitors", list(TRAFFIC), default=current, key="traffic", on_change=set_traffic)
    st.caption(f"{rate_now:,} shopper actions per second")
    paused = bool(ctrl.get("paused", False))
    if paused:
        st.markdown('<div class="sale-on">The shop is closed: no new shoppers arrive.</div>', unsafe_allow_html=True)
    if st.button("Reopen the shop" if paused else "Close the shop for now"):
        db.control.update_one({"_id": "producer"}, {"$set": {"paused": not paused}}, upsert=True)
        st.rerun()

    st.divider()
    st.markdown("### Flash sale")
    flash = active_flash()
    top_products = list(db.products.find({}, {"brand": 1, "category_code": 1, "price": 1, "category_id": 1})
                        .sort("sample_views", -1).limit(300))
    if flash:
        name, ref = nice_name(flash["product"], flash["product"]["product_id"])
        st.markdown(f'<div class="sale-on">On now: {esc(name)} ({esc(ref)}), until '
                    f'{flash["until"]:%H:%M} UTC</div>', unsafe_allow_html=True)
        if st.button("End the flash sale"):
            db.control.update_one({"_id": "flash_sale"}, {"$set": {"active": False}})
            st.rerun()
    elif not top_products:
        st.caption("The product list is empty. Run ProductCatalogJob first (README step 5).")
    else:
        options = {}
        for p in top_products:
            name, ref = nice_name(p, p["_id"])
            options[f"{name} ({ref})"] = p
        names = list(options)
        choice = st.selectbox("Product on sale", names, index=min(150, len(names) - 1))
        with st.expander("Sale settings"):
            vps = st.slider("Extra visitors per second", 10, 200, 40, 10)
            cart_ratio = st.slider("Share who add it to the cart", 0.0, 0.6, 0.15, 0.05)
            minutes = st.slider("Length (minutes)", 1, 10, 3)
        if st.button("Start flash sale", type="primary"):
            p = options[choice]
            db.control.replace_one({"_id": "flash_sale"}, {
                "_id": "flash_sale", "active": True, "views_per_sec": vps, "cart_ratio": cart_ratio,
                "purchase_ratio": 0.4, "started": utcnow(), "until": utcnow() + timedelta(minutes=minutes),
                "product": {"product_id": int(p["_id"]), "brand": p.get("brand"),
                            "category_code": p.get("category_code"), "category_id": p.get("category_id"),
                            "price": float(p.get("price") or 0)},
            }, upsert=True)
            st.toast("Flash sale started. Watch “Selling fast right now”.")
            st.rerun()

    st.divider()
    with st.expander("Alert settings"):
        spike_min_views = st.slider("Selling fast: at least this many views in 5 min", 10, 1000, 100, 10)
        spike_ratio = st.slider("Selling fast: times the usual level", 1.5, 20.0, 5.0, 0.5)
        lc_min_views = st.slider("Few carts: at least this many views in the last hour", 20, 1000, 50, 10)
        lc_max_rate = st.slider("Few carts: cart rate below", 0.0, 0.10, 0.01, 0.005, format="%.3f")





# =====================================================================================
# Shared queries
# =====================================================================================
def window_totals(ends):
    """Store-wide totals of the given windows (one MongoDB aggregation, uses the window_end index)."""
    rows = db.product_windows.aggregate([
        {"$match": {"window_end": {"$in": list(ends)}}},
        {"$group": {"_id": "$window_end", "views": {"$sum": "$views"}, "carts": {"$sum": "$carts"},
                    "orders": {"$sum": "$purchases"}, "revenue": {"$sum": "$purchase_value"},
                    "last": {"$max": "$last_event_ts"}}}])
    return {r["_id"]: r for r in rows}


def trending():
    """Products with many more views in the last 5 minutes than in the previous 30 minutes.
    Returns (table, number of earlier windows available)."""
    cur_end = current_window_end()
    if cur_end is None:
        return pd.DataFrame(), 0
    base_ends = [cur_end - timedelta(minutes=5 * k) for k in range(1, 7)]   # previous 30 min, no overlap
    n_base = len(db.product_windows.distinct("window_end", {"window_end": {"$in": base_ends}}))
    if n_base < MIN_BASE_WINDOWS:
        return pd.DataFrame(), n_base
    cur = pd.DataFrame(list(db.product_windows.find(
        {"window_end": cur_end, "views": {"$gte": spike_min_views}},
        {"product_id": 1, "views": 1, "carts": 1, "purchases": 1})))
    if cur.empty:
        return cur, n_base
    base = {d["_id"]: d["views"] for d in db.product_windows.aggregate([
        {"$match": {"window_end": {"$in": base_ends}, "product_id": {"$in": cur.product_id.tolist()}}},
        {"$group": {"_id": "$product_id", "views": {"$sum": "$views"}}}])}
    cur["usual"] = cur.product_id.map(lambda p: base.get(p, 0) / n_base)
    cur["times"] = (cur.views + 1) / (cur.usual + 1)
    return cur[cur.times >= spike_ratio].sort_values("times", ascending=False), n_base


def change(now, before):
    if not before:
        return '<span class="chg flat">no earlier data yet</span>'
    pct = (now - before) / before
    cls = "up" if pct > 0.02 else "down" if pct < -0.02 else "flat"
    arrow = "▲" if cls == "up" else "▼" if cls == "down" else "■"
    return f'<span class="chg {cls}">{arrow} {abs(pct):.0%} vs the 5 minutes before</span>'


def status_pill():
    m = list(db.stream_metrics.find({"written_at": {"$gte": utcnow() - timedelta(seconds=60)}}, {"rows": 1}))
    rate = sum(x["rows"] for x in m) / 60
    cur_end = current_window_end()
    last = window_totals([cur_end]).get(cur_end, {}).get("last") if cur_end else None
    lag = (utcnow() - last).total_seconds() if last else None
    if m and lag is not None:
        st.markdown(f'<span class="status{" off" if lag > 60 else ""}"><span class="dot"></span>'
                    f'Live: figures include shopper actions up to {lag:,.0f} s ago, '
                    f'{rate:,.0f} actions per second</span>', unsafe_allow_html=True)
    else:
        st.markdown('<span class="status off"><span class="dot"></span>Waiting for shoppers: start the '
                    'producer and the streaming job</span>', unsafe_allow_html=True)


# =====================================================================================
# Page
# =====================================================================================
st.markdown("# 🏷️ ShopFlow")
st.fragment(run_every=REFRESH)(status_pill)()

tab_now, tab_hot, tab_fix, tab_carts, tab_cats, tab_tech = st.tabs([
    "Overview", "Selling fast", "Products to fix", "Unpaid carts", "Categories & brands", "How it works"])


# -------------------------------------------------------------------------------------
# Overview: the last 5 minutes, the last hour, and what needs attention
# -------------------------------------------------------------------------------------
@st.fragment(run_every="5s")
def overview():
    cur_end = current_window_end()
    if cur_end is None:
        st.info("No shoppers yet. Start the producer and the streaming job (README step 6).")
        return
    prev_end = cur_end - timedelta(minutes=5)
    tot = window_totals([cur_end, prev_end])
    now, before = tot.get(cur_end, {}), tot.get(prev_end, {})

    def tile(cls, label, key, money=False, tip=""):
        v, b = now.get(key, 0) or 0, before.get(key, 0) or 0
        val = f"${v:,.0f}" if money else f"{v:,}"
        return (f'<div class="kpi {cls}" title="{esc(tip)}"><div class="lbl">{label}</div>'
                f'<div class="val">{val}</div>{change(v, b)}</div>')

    st.markdown(f'<div class="period">Last 5 minutes <span>{cur_end - timedelta(minutes=5):%H:%M}–'
                f'{cur_end:%H:%M} UTC</span></div>', unsafe_allow_html=True)
    st.markdown('<div class="kpis">'
                + tile("view", "Product views", "views", tip="Times a product page was opened")
                + tile("cart", "Added to cart", "carts", tip="Add-to-cart clicks")
                + tile("buy", "Orders", "orders", tip="Purchased items")
                + tile("money", "Revenue", "revenue", money=True, tip="Value of purchased items")
                + '</div>', unsafe_allow_html=True)

    summ = db.insight_summary.find_one({"_id": "latest"}) or {}
    views_h, orders_h = summ.get("views", 0) or 0, summ.get("purchases", 0) or 0
    st.markdown('<div class="period">Last hour <span>recalculated every minute</span></div>',
                unsafe_allow_html=True)
    st.markdown(f"""
<div class="tagrow">
  <div class="pricetag"><div class="big">${summ.get('waiting_value', 0) or 0:,.0f}</div>
       <div class="small">in carts but not bought (estimate)</div></div>
  <div class="side-figure"><div class="big">${summ.get('revenue', 0) or 0:,.0f}</div>
       <div class="small">revenue</div></div>
  <div class="side-figure"><div class="big">{orders_h:,}</div><div class="small">orders</div></div>
  <div class="side-figure"><div class="big">{orders_h / max(views_h, 1) * 100:.1f}</div>
       <div class="small">orders per 100 product views</div></div>
</div>""", unsafe_allow_html=True)

    # activity over the last hour: non-overlapping 5-minute windows
    ends = [cur_end - timedelta(minutes=5 * k) for k in range(12)]
    series = pd.DataFrame([{"time": e, "Product views": r["views"], "Orders": r["orders"],
                            "Revenue": r["revenue"]} for e, r in window_totals(ends).items()])
    left, right = st.columns([1.35, 1], gap="large")
    with left:
        st.markdown("#### Store activity, last hour")
        if len(series) >= 2:
            series = series.sort_values("time")
            base = alt.Chart(series).encode(x=alt.X("time:T", title=None, axis=alt.Axis(format="%H:%M")))
            views = base.mark_area(color=BLUE, opacity=.18, line={"color": BLUE}).encode(
                y=alt.Y("Product views:Q", title="product views per 5 min"))
            orders = base.mark_line(color=GREEN, strokeWidth=3, point=True).encode(
                y=alt.Y("Orders:Q", title="orders per 5 min", axis=alt.Axis(titleColor=GREEN)))
            st.altair_chart(alt.layer(views, orders).resolve_scale(y="independent").properties(height=260),
                            use_container_width=True)
            st.caption("Blue area: product views. Green line: orders. Each point is one 5-minute period.")
        else:
            st.caption("The chart appears after 10 minutes of activity.")

    with right:
        st.markdown("#### Needs your attention")
        items = []
        hot, n_base = trending()
        if not hot.empty:
            info = product_info(hot.product_id.head(2))
            for r in hot.head(2).itertuples():
                name, ref = nice_name(info.get(r.product_id), r.product_id)
                items.append(("hot", "🔥", f"{name} is selling fast",
                              f"{r.views:,} views in 5 min, {r.times:.0f}× the usual", ref, "Check stock"))
        lc = list(db.insight_low_conversion.find({"views": {"$gte": lc_min_views},
                                                  "view_to_cart": {"$lte": lc_max_rate}})
                  .sort("views", -1).limit(1))
        for r in lc:
            name, ref = nice_name(r, r["product_id"])
            items.append(("fix", "🔍", f"{name}: many looks, no carts",
                          f"{r.get('views', 0):,} views and {r.get('carts', 0)} carts in the last hour", ref, "Review page"))
        ab = list(db.insight_abandoned.find().sort("waiting_value", -1).limit(1))
        for r in ab:
            name, ref = nice_name(r, r["product_id"])
            items.append(("cart", "🛒", f"{name}: ${r['waiting_value']:,.0f} left in carts",
                          f"{r.get('carts', 0)} added to cart, {r.get('purchases', 0)} bought in the last hour", ref,
                          "Send reminder"))
        if not items:
            msg = ("Nothing urgent right now." if n_base >= MIN_BASE_WINDOWS else
                   "Collecting a baseline for the alerts: they start about 15 minutes after the store opens.")
            st.markdown(f'<div class="calm">{msg}</div>', unsafe_allow_html=True)
        for cls, ico, what, why, ref, act in items:
            st.markdown(f'<div class="todo {cls}"><div class="ico">{ico}</div><div><div class="what">'
                        f'{esc(what)}</div><div class="why">{esc(why)}<br>{esc(ref)}</div></div>'
                        f'<div class="act">Suggested<br><b>{act}</b></div></div>', unsafe_allow_html=True)


with tab_now:
    overview()


# -------------------------------------------------------------------------------------
# Selling fast
# -------------------------------------------------------------------------------------
@st.fragment(run_every=REFRESH)
def selling_fast():
    st.markdown('<p class="section-note">Products getting many more views in the last 5 minutes than in the '
                'previous half hour. A sudden rush can empty the stock, so check it early. Change the limits '
                'under “Alert settings” in the sidebar.</p>', unsafe_allow_html=True)
    hot, n_base = trending()
    if n_base < MIN_BASE_WINDOWS:
        st.markdown(f'<div class="calm">Learning what a normal level looks like for each product: '
                    f'{n_base * 5} of {MIN_BASE_WINDOWS * 5} minutes recorded. Alerts appear after that.</div>',
                    unsafe_allow_html=True)
        return
    if hot.empty:
        st.markdown(f'<div class="calm">Nothing unusual: no product has {spike_ratio:g}× its normal views '
                    f'(and at least {spike_min_views} views) right now.</div>', unsafe_allow_html=True)
        return
    info = product_info(hot.product_id.head(9))
    flash = active_flash()
    flash_id = flash["product"]["product_id"] if flash else None
    cards = []
    for r in hot.head(9).itertuples():
        name, ref = nice_name(info.get(r.product_id), r.product_id)
        is_flash = r.product_id == flash_id
        cards.append(
            f'<div class="hot{" flash" if is_flash else ""}">'
            f'{"<span class=badge>Your flash sale</span>" if is_flash else ""}'
            f'<div class="times">{r.times:.1f}× <span>normal</span></div>'
            f'<div class="name">{esc(name)}</div>'
            f'<div class="meta">{r.views:,} views in the last 5 min (normally {r.usual:,.0f})<br>'
            f'{r.carts:,} added to cart, {r.purchases:,} bought<br>{esc(ref)}</div></div>')
    st.markdown(f'<div class="hot-grid">{"".join(cards)}</div>', unsafe_allow_html=True)


with tab_hot:
    selling_fast()


# -------------------------------------------------------------------------------------
# Products to fix: many views, few add-to-carts
# -------------------------------------------------------------------------------------
@st.fragment(run_every="10s")
def products_to_fix():
    st.markdown('<p class="section-note">Products that many shoppers opened in the last hour but almost nobody '
                'added to the cart. Shoppers are interested but something stops them: often the price, the '
                'photos or missing details.</p>', unsafe_allow_html=True)
    lc = pd.DataFrame(list(db.insight_low_conversion.find(
        {"views": {"$gte": lc_min_views}, "view_to_cart": {"$lte": lc_max_rate}})))
    if lc.empty:
        st.markdown('<div class="calm">No product matches the limits in “Alert settings”. Lower the minimum '
                    'views to see more.</div>', unsafe_allow_html=True)
        return
    lc = lc.sort_values("views", ascending=False).head(12)
    vmax = lc.views.max()
    rows = []
    for r in lc.itertuples():
        name, ref = nice_name({"brand": getattr(r, "brand", None), "category_code": getattr(r, "category_code", None), "price": getattr(r, "price", None)}, r.product_id)
        rows.append(
            f'<div class="row"><div class="who">{esc(name)}<small>{esc(ref)}</small></div>'
            f'<div class="bar"><i style="width:{100 * r.views / vmax:.0f}%"></i></div>'
            f'<div class="val">{r.views:,}<small>views, {r.carts} to cart</small></div></div>')
    st.markdown(f'<div class="rows">{"".join(rows)}</div>', unsafe_allow_html=True)
    st.caption("Bar length = views in the last hour. Recalculated every minute by Spark SQL.")


with tab_fix:
    products_to_fix()


# -------------------------------------------------------------------------------------
# Unpaid carts
# -------------------------------------------------------------------------------------
@st.fragment(run_every="10s")
def unpaid_carts():
    summ = db.insight_summary.find_one({"_id": "latest"}) or {}
    st.markdown(f'<p class="section-note">About <b>${summ.get("waiting_value", 0) or 0:,.0f}</b> of products '
                'were put in carts in the last hour and not bought. These are the products with the most '
                'value left behind: good candidates for a reminder email or a small discount.</p>',
                unsafe_allow_html=True)
    ab = pd.DataFrame(list(db.insight_abandoned.find().sort("waiting_value", -1).limit(12)))
    if ab.empty:
        st.markdown('<div class="calm">No cart activity in the last hour yet.</div>', unsafe_allow_html=True)
        return
    ab["product"] = [" ".join(nice_name({"brand": getattr(r, "brand", None), "category_code": getattr(r, "category_code", None)},
                                        r.product_id)[0].split()[:3]) + f" #{r.product_id}" for r in ab.itertuples()]
    chart = (alt.Chart(ab).mark_bar(color=CORAL, cornerRadiusEnd=3, height=18)
             .encode(x=alt.X("waiting_value:Q", title="value left in carts, last hour",
                             axis=alt.Axis(format="$,.0f", grid=False)),
                     y=alt.Y("product:N", sort="-x", title=None),
                     tooltip=[alt.Tooltip("product:N", title="Product"),
                              alt.Tooltip("waiting_value:Q", title="Left in carts", format="$,.0f"),
                              alt.Tooltip("carts:Q", title="Added to cart"),
                              alt.Tooltip("purchases:Q", title="Bought")])
             .properties(height=34 * len(ab))
             .configure_axis(labelFont="Figtree", labelFontSize=13, labelColor=INK, domain=False,
                             ticks=False, labelLimit=260)
             .configure_view(stroke=None))
    st.altair_chart(chart, use_container_width=True)
    st.caption("How it is estimated: for each product, the value of add-to-cart clicks minus the value bought "
               "in the same hour. Carts are not matched to individual shoppers, so it is an estimate.")


with tab_carts:
    unpaid_carts()


# -------------------------------------------------------------------------------------
# Categories & brands
# -------------------------------------------------------------------------------------
@st.fragment(run_every="10s")
def categories():
    cat = pd.DataFrame(list(db.funnel_category.find({"views": {"$gte": 100}})))
    if cat.empty:
        st.markdown('<div class="calm">Appears about a minute after the store opens.</div>', unsafe_allow_html=True)
        return
    cat["name"] = cat.name.replace("unknown", "other").str.capitalize()
    cat["orders_per_100"] = cat.purchases / cat.views * 100
    cat["carts_per_100"] = cat.carts / cat.views * 100
    has_rev = "revenue" in cat and cat.revenue.notna().any()
    sort_col = "revenue" if has_rev else "purchases"
    cat = cat.sort_values(sort_col, ascending=False)

    st.markdown('<p class="section-note">How each category performed in the last hour. '
                '“Orders per 100 views” is the share of product views that ended in a purchase: '
                'compare categories to see where shoppers buy and where they only browse.</p>',
                unsafe_allow_html=True)
    left, right = st.columns([1, 1.25], gap="large")
    with left:
        metric = "revenue" if has_rev else "purchases"
        st.markdown("#### " + ("Revenue by category" if has_rev else "Orders by category"))
        st.altair_chart(alt.Chart(cat).mark_bar(color=GREEN, cornerRadiusEnd=3, height=20).encode(
            x=alt.X(f"{metric}:Q", title=None, axis=alt.Axis(format="$,.0f" if has_rev else ",d", grid=False)),
            y=alt.Y("name:N", sort="-x", title=None),
            tooltip=["name", "views", "carts", "purchases"] + (["revenue"] if has_rev else []))
            .properties(height=34 * len(cat)).configure_view(stroke=None)
            .configure_axis(labelFont="Figtree", labelFontSize=13, labelColor=INK, domain=False, ticks=False),
            use_container_width=True)
    with right:
        st.markdown("#### Where shoppers buy and where they only look")
        cols = ["name", "views", "carts_per_100", "orders_per_100"] + (["revenue"] if has_rev else [])
        st.dataframe(cat[cols], hide_index=True, width="stretch", column_config={
            "name": "Category", "views": st.column_config.NumberColumn("Views", format="%d"),
            "carts_per_100": st.column_config.NumberColumn("Add to cart per 100 views", format="%.1f"),
            "orders_per_100": st.column_config.ProgressColumn("Orders per 100 views", format="%.1f",
                                                              min_value=0, max_value=float(max(cat.orders_per_100.max(), 1))),
            "revenue": st.column_config.NumberColumn("Revenue", format="dollar")})
        st.caption("In this dataset some orders have no add-to-cart step, so a category can have more orders "
                   "than carts.")

    st.markdown("#### Brands")
    br = pd.DataFrame(list(db.funnel_brand.find({"views": {"$gte": 100}})))
    if not br.empty:
        br["name"] = br.name.replace("unknown", "no brand").map(
            lambda b: b.upper() if len(b) <= 3 else b.title())
        br["orders_per_100"] = br.purchases / br.views * 100
        cols = ["name", "views", "purchases", "orders_per_100"] + (["revenue"] if "revenue" in br else [])
        br = br.sort_values("revenue" if "revenue" in br else "purchases", ascending=False)
        st.dataframe(br[cols].head(15), hide_index=True, width="stretch", column_config={
            "name": "Brand", "views": "Views", "purchases": "Orders",
            "orders_per_100": st.column_config.NumberColumn("Orders per 100 views", format="%.1f"),
            "revenue": st.column_config.NumberColumn("Revenue", format="dollar")})


with tab_cats:
    categories()


# -------------------------------------------------------------------------------------
# How it works (for the course demo): sketches and pipeline health
# -------------------------------------------------------------------------------------
with tab_tech:
    st.markdown('<p class="section-note">The technical side of the dashboard: how accurate the memory-saving '
                'sketches are, and how fast data moves from Kafka to this page.</p>', unsafe_allow_html=True)
    tab_sketch, tab_health = st.tabs(["Sketch lab", "Pipeline health"])
with tab_sketch:
    st.markdown("The streaming job counts the exact views per product and, in parallel, keeps a "
                "**Count-Min Sketch** of fixed size per window. Rebuild the sketch with another size to see "
                "what saving memory costs in accuracy.")
    s1, s2 = st.columns(2)
    w_sel = s1.select_slider("Sketch width w (columns)", [20, 50, 100, 200, 500, 1000, 2719, 5000, 10000], 2719)
    d_sel = s2.slider("Sketch depth d (rows)", 1, 8, 5)


@st.fragment(run_every="5s")
def sketch_lab(w: int, d: int):
    cur_end = current_window_end()
    if cur_end is None:
        st.info("No data yet.")
        return
    df = pd.DataFrame(list(db.product_windows.find({"window_end": cur_end},
                                                   {"product_id": 1, "views": 1, "users_hll": 1})))
    df = df[df.views > 0] if not df.empty else df
    if df.empty:
        st.info("The current window has no views yet.")
        return
    ids, exact = df.product_id.to_numpy(np.int64), df.views.to_numpy(np.int64)
    n_total, n_items = int(exact.sum()), len(exact)

    est = cms.build_and_estimate(ids, exact, w, d)
    err = est - exact
    eps = np.e / w
    true_top = set(ids[np.argsort(-exact)[:10]])
    est_top = set(ids[np.argsort(-est)[:10]])
    sketch_kb = w * d * 8 / 1024
    exact_kb = n_items * 16 / 1024          # lower bound: 8-byte id + 8-byte counter per product

    st.markdown(f"#### Count-Min Sketch on the current window ({n_total:,} views, {n_items:,} products)")
    c = st.columns(5)
    c[0].metric("Sketch memory", f"{sketch_kb:,.1f} KB", f"{sketch_kb / exact_kb:.0%} of exact" if exact_kb else None,
                delta_color="off")
    c[1].metric("Mean over-count", f"{err.mean():.2f} views")
    c[2].metric("Max over-count", f"{err.max():,}")
    c[3].metric(f"Within ε·N = {eps * n_total:,.0f}", f"{(err <= eps * n_total).mean():.1%}",
                f"target ≥ {1 - np.exp(-d):.1%}", delta_color="off")
    c[4].metric("Top-10 found", f"{len(true_top & est_top)}/10")

    curve = []
    for ww in [20, 50, 100, 200, 500, 1000, 2719, 5000, 10000]:
        e = cms.build_and_estimate(ids, exact, ww, d) - exact
        curve.append({"width": ww, "mean over-count": e.mean(), "chosen": ww == w})
    curve = pd.DataFrame(curve)
    left, right = st.columns(2)
    left.caption(f"Mean over-count vs width. The exact map needs at least {exact_kb:,.0f} KB "
                 "and grows with the catalogue.")
    base = alt.Chart(curve).encode(x=alt.X("width:Q", scale=alt.Scale(type="log"), title="width (log)"),
                                   y=alt.Y("mean over-count:Q", title="mean over-count (views)"))
    left.altair_chart(base.mark_line(color=BLUE) + base.mark_point(filled=True, size=90, color=CORAL)
                      .transform_filter("datum.chosen"), use_container_width=True)

    hh = db.heavy_hitters.find_one({"window_end": cur_end})
    if hh:
        exact_map = dict(zip(ids.tolist(), exact.tolist()))
        t = pd.DataFrame(hh["top"][:10])
        t["exact_views"] = t.product_id.map(lambda p: exact_map.get(p, 0))
        t["over_count"] = t.est_views - t.exact_views
        info = product_info(t.product_id)
        t["product"] = [nice_name(info.get(p), p)[0] + f" #{p}" for p in t.product_id]
        right.caption(f"Top products from the streaming sketch (w={hh['cms_width']}, d={hh['cms_depth']}, "
                      f"{hh['cms_memory_bytes'] / 1024:.0f} KB) next to the exact count. The two are saved by "
                      "separate queries a few seconds apart, so a small difference below zero is timing, "
                      "not sketch error (the sketch never under-counts).")
        right.dataframe(t[["product", "est_views", "exact_views", "over_count"]], hide_index=True,
                        width="stretch", height=300)
        # The CMS bounds each count; it does not promise that the bounded candidate list holds every
        # true top product. Recall: how many of the exact top-10 (ties included) the stream returned.
        k = min(10, len(exact))
        kth = np.sort(exact)[::-1][k - 1]
        truth = set(ids[exact >= kth].tolist())
        found = len(set(t.product_id.tolist()) & truth)
        right.metric("Streaming top-10 recall", f"{min(found, k)}/{k}",
                     "from the sketch's candidate list, ties counted", delta_color="off")

    st.markdown("#### HyperLogLog: distinct shoppers per product")
    st.caption("Each product window also stores `users_hll`, the number of different shoppers estimated with "
               "HyperLogLog (416 bytes per product, about 5% error). Its accuracy against the exact count is "
               "measured offline by SketchEval: see `results/hll_eval.csv`.")
    top = df.sort_values("users_hll", ascending=False).head(5)
    info = product_info(top.product_id)
    top["product"] = [nice_name(info.get(p), p)[0] + f" #{p}" for p in top.product_id]
    st.dataframe(top[["product", "views", "users_hll"]], hide_index=True, width="stretch",
                 column_config={"views": "Views", "users_hll": "Different shoppers (HLL estimate)"})


with tab_sketch:
    sketch_lab(w_sel, d_sel)


@st.fragment(run_every="5s")
def health():
    m = pd.DataFrame(list(db.stream_metrics.find({"written_at": {"$gte": utcnow() - timedelta(minutes=15)}})
                          .sort("written_at", 1)))
    status = db.control.find_one({"_id": "producer_status"}) or {}
    if m.empty:
        st.info("No micro-batches in the last 15 minutes.")
        return
    trig = float(str(m.trigger.iloc[-1]).split()[0]) if "trigger" in m else 5.0
    m["events per second"] = m.rows / trig
    m["average"] = m.latency_avg_ms / 1000
    m["oldest event"] = m.latency_max_ms / 1000
    c = st.columns(4)
    c[0].metric("Producer sends", f"{status.get('actual_rate', 0):,.0f}/s",
                f"target {status.get('target_rate', 0):,.0f}/s", delta_color="off")
    c[1].metric("Spark processes", f"{m['events per second'].tail(12).mean():,.0f}/s")
    c[2].metric("Median latency", f"{m['average'].tail(12).median():.1f} s")
    c[3].metric("Micro-batches (15 min)", f"{len(m):,}")
    left, right = st.columns(2)
    thr = alt.Chart(m).mark_area(color=BLUE, opacity=.25, line={"color": BLUE}).encode(
        x=alt.X("written_at:T", title=None), y=alt.Y("events per second:Q"))
    left.caption("Events per second, per micro-batch")
    left.altair_chart(thr, use_container_width=True)
    lat = m.melt(id_vars="written_at", value_vars=["average", "oldest event"], var_name="", value_name="seconds")
    right.caption("Kafka → Spark → MongoDB latency per micro-batch")
    right.altair_chart(alt.Chart(lat).mark_line().encode(
        x=alt.X("written_at:T", title=None), y="seconds:Q",
        color=alt.Color(":N", scale=alt.Scale(range=[GREEN, CORAL]), legend=alt.Legend(orient="top", title=None))),
        use_container_width=True)
    st.caption("Kafka topic shop-events, 3 partitions, key = product_id. Spark trigger every 5 s.")


with tab_health:
    health()
