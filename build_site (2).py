"""
Будує публічну сторінку дашборду з архіву.

Результат — папка site/:
  index.html             сторінка з мапою, фільтрами й графіками;
  data/meta.json         довідники і помісячні зведення, потрібні одразу;
  data/r/<регіон>.json   помісячна деталізація за регіоном (після кліку по області);
  data/p/<n>.json        помісячна деталізація за групою рекламодавців (після вибору рекламодавця);
  data/d/<рік>.json      зведення за днями й рекламодавцями (коли обрано довільні дні);
  data/dr/<рік>.json     зведення за днями й регіонами (мапа для довільних днів);
  data/tm.json,          регіональна деталізація розмічених рекламодавців помісячно й за днями
  data/td/<рік>.json     (фільтри за категорією й політичною силою).
Так сторінка відкривається швидко: решта даних вантажиться лише тоді, коли потрібна.

Витрати подаються діапазоном. Meta повідомляє витрати кожного оголошення діапазоном
(наприклад, 100–199 доларів), тож для будь-якого набору оголошень рахуємо:
  L — суму нижніх меж оголошень із витратами від 100 (гарантований мінімум);
  H — суму верхніх меж тих самих оголошень;
  S — суму верхніх меж дрібних оголошень (найнижчий діапазон Meta, 0–99), нижня межа яких 0.
Загальні витрати лежать між L і H + S. Для оголошень, що показувалися й за кордоном,
рахується лише частка показів в Україні (див. collect.spend_range).

Розмітка рекламодавців (категорія, політична сила, актор) береться лише з перевірених
рядків вкладки «атрибуція» (файл public_attribution.json в архіві).
"""

import json
import os
import re
import shutil
from datetime import date, datetime, timezone
from pathlib import Path

import collect as C

SITE_DIR = Path("site")
TEMPLATE = Path("site_template.html")
MAP_FILE = Path("ukraine_map.json")
SHARDS = 256
VK = ["L", "H", "S", "n", "k"]


def dump(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")


def add(cube, key, vals):
    cell = cube.get(key)
    if cell is None:
        cube[key] = list(vals)
    else:
        for j, x in enumerate(vals):
            cell[j] += x


def table(rows, keys):
    cols = {k: [] for k in keys}
    for row in rows:
        for k, val in zip(keys, row):
            cols[k].append(val)
    return cols


def rows_of(cube, key_fn):
    """Рядки куба: ключ (перетворений key_fn) + округлені суми й лічильники."""
    return sorted(tuple(key_fn(k)) + (round(c[0]), round(c[1]), round(c[2]), c[3], c[4])
                  for k, c in cube.items())


def main():
    if not C.archive_files():
        print("Архів порожній, сторінку не будуємо.")
        return
    rates = C.load_rates()
    fetched = set()
    start_month = C.covered_from(C.load_coverage())
    day0 = date.fromisoformat(start_month + "-01")
    ukraine = json.loads(MAP_FILE.read_text(encoding="utf-8"))
    public = (json.loads(C.PUBLIC_ATTR_FILE.read_text(encoding="utf-8"))
              if C.PUBLIC_ATTR_FILE.exists() else {})

    regions = [[r["iso"], r["name"]] for r in sorted(ukraine["regions"], key=lambda r: r["name"])]
    regions += [[C.OUTSIDE_CODE, "Поза Україною"], [C.UNKNOWN_CODE, "Регіон невідомий"]]
    g_index = {code: i for i, (code, _) in enumerate(regions)}

    page_names = {}            # page_id -> (остання дата, назва)
    a, full = {}, {}           # помісячно: (місяць, сторінка, дисклеймер[, регіон]) -> [L, H, S, n, k]
    da, dr = {}, {}            # за днями: (рік, день, сторінка, дисклеймер) / (рік, день, дисклеймер, регіон)
    tm, td = {}, {}            # розмічені сторінки з регіонами: помісячно / за днями
    stats = {"ads": 0, "small": 0, "open": 0, "no_rate": 0, "no_regions": 0, "partial_fields": 0}
    seen, last_t = set(), 0

    for ad in C.iter_archive():
        if ad["id"] in seen:
            continue
        seen.add(ad["id"])
        v = C.ad_values(ad, rates, fetched)
        if v["day"] == "unknown" or C.month_key(v["day"]) < start_month:
            continue
        month = C.month_key(v["day"])
        d = date.fromisoformat(v["day"])
        t, year = (d - day0).days, d.year
        last_t = max(last_t, t)
        pid = str(ad.get("page_id", ""))
        name = ad.get("page_name", "") or "(без назви)"
        if pid not in page_names or v["day"] >= page_names[pid][0]:
            page_names[pid] = (v["day"], name)
        disc = int(v["disc"])
        r = C.spend_range(v, rates, fetched)
        stats["ads"] += 1
        stats["partial_fields"] += int(bool(ad.get("_missing_fields")))
        stats["small"] += int(r["small"])
        stats["open"] += int(r["open"])
        stats["no_rate"] += int(r["no_rate"])
        stats["no_regions"] += int(not r["shares"])
        small = int(r["small"])
        tagged = pid in public

        def vals(k):
            if small:
                return (0.0, 0.0, r["hi"] * k, 1, 1)
            return (r["lo"] * k, r["hi"] * k, 0.0, 1, 0)

        ua = vals(r["ua"])
        add(a, (month, pid, disc), ua)
        add(da, (year, t, pid, disc), ua)
        for code, share in r["shares"].items():
            g, rv = g_index[code], vals(share)
            add(full, (month, pid, disc, g), rv)
            add(dr, (year, t, disc, g), rv)
            if tagged:
                add(tm, (month, pid, disc, g), rv)
                add(td, (year, t, pid, disc, g), rv)

    months = sorted({k[0] for k in a})
    m_index = {m: i for i, m in enumerate(months)}
    tot = {}
    for (m, pid, d), c in a.items():
        x = tot.setdefault(pid, [0.0, 0.0])
        x[0] += c[0]
        x[1] += c[1] + c[2]
    pages = sorted(page_names, key=lambda p: (-tot.get(p, [0, 0])[0], -tot.get(p, [0, 0])[1]))
    p_index = {p: i for i, p in enumerate(pages)}

    # Довідники розмітки: лише перевірені рядки й лише сторінки, що є на дашборді.
    cats = sorted({public[p][0] for p in pages if p in public and public[p][0]})
    forces = sorted({public[p][1] for p in pages if p in public and public[p][1]})
    actors = sorted({public[p][2] for p in pages if p in public and public[p][2]})
    ci, fi, ai = ({x: i for i, x in enumerate(lst)} for lst in (cats, forces, actors))
    tags = {"c": [], "f": [], "a": []}
    for p in pages:
        c, f, act = public.get(p, ["", "", ""])
        tags["c"].append(ci.get(c, -1))
        tags["f"].append(fi.get(f, -1))
        tags["a"].append(ai.get(act, -1))

    rb, region_files, page_files = {}, {i: [] for i in range(len(regions))}, {i: [] for i in range(SHARDS)}
    for (m, p, d, g), c in full.items():
        mi, pi = m_index[m], p_index[p]
        add(rb, (mi, d, g), c)
        row = (round(c[0]), round(c[1]), round(c[2]), c[3], c[4])
        region_files[g].append((mi, pi, d) + row)
        page_files[pi % SHARDS].append((mi, pi, d, g) + row)

    if SITE_DIR.exists():
        shutil.rmtree(SITE_DIR)
    data_dir = SITE_DIR / "data"

    # Точні суми зі звіту Meta за весь час — для звірки в таблиці рекламодавців.
    report_path = C.find_latest_report()
    rep = None
    if report_path:
        df = C.read_report(report_path).set_index("page_id")
        m = re.search(r"(\d{4})-(\d{2})-(\d{2})", os.path.basename(report_path))
        rep = {"date": f"{m.group(3)}.{m.group(2)}.{m.group(1)}" if m else "", "e": [], "s": []}
        for p in pages:
            inrep = p in df.index
            rep["e"].append(round(float(df.at[p, "spend_usd_exact_part"])) if inrep else -1)
            rep["s"].append(int(df.at[p, "rows_under_100_usd"]) if inrep else 0)

    years = sorted({k[0] for k in da})
    last_update = (C.LAST_SUCCESS_FILE.read_text().strip()
                   if C.LAST_SUCCESS_FILE.exists() else "невідомо")
    dump(data_dir / "meta.json", {
        "updated": last_update,
        "built": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "from_month": start_month,
        "day0": day0.isoformat(),
        "last_t": last_t,
        "years": years,
        "partial_months": C.PARTIAL,
        "months": months,
        "pages": [[p, page_names[p][1]] for p in pages],
        "tags": tags, "cats": cats, "forces": forces, "actors": actors,
        "regions": regions,
        "shards": SHARDS,
        "a": table(rows_of(a, lambda k: (m_index[k[0]], p_index[k[1]], k[2])), ["m", "p", "d"] + VK),
        "rb": table(sorted((k[0], k[1], k[2], round(c[0]), round(c[1]), round(c[2]), c[3], c[4])
                           for k, c in rb.items()), ["m", "d", "g"] + VK),
        "rep": rep,
        "stats": {**stats, "pages": len(pages), "tagged_pages": sum(1 for p in pages if p in public)},
    })
    for g, rows in region_files.items():
        dump(data_dir / "r" / f"{regions[g][0]}.json", table(sorted(rows), ["m", "p", "d"] + VK))
    for k, rows in page_files.items():
        dump(data_dir / "p" / f"{k}.json", table(sorted(rows), ["m", "p", "d", "g"] + VK))
    dump(data_dir / "tm.json",
         table(rows_of(tm, lambda k: (m_index[k[0]], p_index[k[1]], k[2], k[3])), ["m", "p", "d", "g"] + VK))
    for y in years:
        dump(data_dir / "d" / f"{y}.json",
             table(rows_of({k: c for k, c in da.items() if k[0] == y},
                           lambda k: (k[1], p_index[k[2]], k[3])), ["t", "p", "d"] + VK))
        dump(data_dir / "dr" / f"{y}.json",
             table(rows_of({k: c for k, c in dr.items() if k[0] == y},
                           lambda k: (k[1], k[2], k[3])), ["t", "d", "g"] + VK))
        dump(data_dir / "td" / f"{y}.json",
             table(rows_of({k: c for k, c in td.items() if k[0] == y},
                           lambda k: (k[1], p_index[k[2]], k[3], k[4])), ["t", "p", "d", "g"] + VK))

    map_json = json.dumps({"width": ukraine["width"], "height": ukraine["height"],
                           "regions": [{"iso": x["iso"], "name": x["name"], "d": x["d"]}
                                       for x in ukraine["regions"]]},
                          ensure_ascii=False, separators=(",", ":"))
    html = TEMPLATE.read_text(encoding="utf-8").replace("/*MAP_JSON*/null", map_json)
    (SITE_DIR / "index.html").write_text(html, encoding="utf-8")
    (SITE_DIR / ".nojekyll").write_text("")
    (SITE_DIR / "README.md").write_text(
        "# Політична реклама Meta в Україні — дашборд ОПОРИ\n\n"
        "Сторінку автоматично генерує конвеєр збору даних. Не редагуйте файли тут вручну: "
        "їх перезаписує щоденне оновлення.\n", encoding="utf-8")
    C.RATES_FILE.write_text(json.dumps(rates, ensure_ascii=False, sort_keys=True, indent=0))
    size = sum(f.stat().st_size for f in data_dir.rglob("*.json"))
    meta = (data_dir / "meta.json").stat().st_size
    print(f"Сторінку побудовано з {start_month}: місяців {len(months)}, сторінок {len(pages)} "
          f"(розмічених {stats_tagged(pages, public)}), оголошень {stats['ads']}; "
          f"meta.json {meta / 1e6:.1f} МБ, усі дані {size / 1e6:.1f} МБ")


def stats_tagged(pages, public):
    return sum(1 for p in pages if p in public)


if __name__ == "__main__":
    main()
