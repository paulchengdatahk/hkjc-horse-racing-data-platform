"""HKJC parser v2 — Phase 1 start.

Parses local HKJC HTML files (downloaded, kept for traceability) into
typed pandas DataFrames. No GCP, no BigQuery, no network in this module:
callers pass a local file path.

Key fixes vs the old GCP code:
- jockey / trainer IDs are taken from the <a href> links
  (jockeyprofile?jockeyid=AVB, trainerprofile?trainerid=CCW),
  NOT from the Chinese name. Names are kept as display labels only.
- horse_id is the code in brackets, e.g. L201; the link
  horse?horseid=HK_2025_L201 is kept as a source ref.
- withdrawn horses (all '---') get finish_position=None and
  status='withdrawn', instead of crashing / inventing a jockey.
- calendar race_count is None (unknown), never [0].
- horse_info keeps trainer / rating / age, which the old code dropped.
"""
import re
from pathlib import Path

import pandas as pd
from bs4 import BeautifulSoup


def _soup(path):
    return BeautifulSoup(Path(path).read_text(encoding="utf-8", errors="ignore"), "lxml")


def _link_id(cell, param):
    a = cell.find("a")
    if not a or not a.get("href"):
        return None
    # Case-insensitive: 2026 HTML uses lowercase jockeyprofile?jockeyid=AVB,
    # 2024 HTML uses JockeyProfile.aspx?JockeyId=PZ (same for trainer/horse).
    m = re.search(rf"{param}=([^&]+)", a["href"], flags=re.IGNORECASE)
    return m.group(1) if m else None


# ---------------------------------------------------------------- calendar
_CN_MONTH = {"一": 1, "二": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7,
             "八": 8, "九": 9, "十": 10, "十一": 11, "十二": 12}


def _header_month(soup):
    """Month shown in the calendar page header, e.g. '二0二六年九月' -> 9.

    Returns None if the header cannot be found.
    """
    text = soup.get_text(" ", strip=True)
    m = re.search(r"年\s*([一二三四五六七八九十]+)\s*月", text)
    if not m:
        return None
    return _CN_MONTH.get(m.group(1))


def parse_calendar(path, year, month):
    """One row per race day: race_date, venue (ST/HV), race_count=None.

    The page header month is checked against the requested year/month.
    HKJC returns the NEXT month's calendar for a no-race month: asking
    for August 2026 returns a page whose header says 二0二六年九月
    (September, summer break, no meetings in August). Trusting the
    filename month invented 7 phantom August race days (2026-08-06/
    09/13/16/20/23/27) that are really September dates. On mismatch,
    return no days and warn — never invent days from the filename.
    """
    soup = _soup(path)
    header_month = _header_month(soup)
    if header_month is not None and header_month != int(month):
        print(f"WARNING: calendar {path} header month is {header_month}, "
              f"requested {year}-{month}: returning no race days "
              f"(HKJC serves another month's calendar for a no-race month)")
        return pd.DataFrame(columns=["race_date", "venue", "race_count"])
    table = soup.find("table", {"class": "table_bd f_fs13"})
    if table is None:
        return pd.DataFrame(columns=["race_date", "venue", "race_count"])
    rows = []
    for td in table.find_all("td", {"class": "calendar"}):
        day = venue = None
        for p in td.find_all("p", recursive=False):
            date_span = p.find("span", {"class": "f_fl f_fs14"})
            if date_span:
                day = date_span.get_text(strip=True)
            loc_span = p.find("span", {"class": "f_fr"})
            if loc_span:
                for img in loc_span.find_all("img"):
                    if img.get("alt"):
                        venue = img["alt"]
                        break
        if day:
            rows.append(
                {
                    "race_date": f"{year}-{month}-{day.zfill(2)}",
                    "venue": venue,
                    "race_count": None,  # unknown until extractor counts races
                }
            )
    return pd.DataFrame(rows, columns=["race_date", "venue", "race_count"])


# ---------------------------------------------------------------- racing result
def parse_racing_result(path):
    """One row per horse per race.

    race_id is derived from the filename:
    local_result_{YYYY-MM-DD}_{race_no}_{venue}.html
    """
    name = Path(path).stem  # local_result_2026-12-09_1_HV
    _, _, date, race_no, venue = name.split("_")
    race_id = f"{date}-{venue}-{race_no}"
    soup = _soup(path)
    table = soup.find("table", {"class": "f_tac table_bd draggable"})
    if table is None:
        # No result table: caller decides cancelled vs failed from
        # other page evidence; here we return an empty frame + flag.
        return pd.DataFrame(), {"race_id": race_id, "has_result_table": False}

    # race-level info: class / distance / marks, going, course
    race_info_text = soup.find(string=re.compile(r"\d+米"))
    race_class = distance_m = marks = None
    if race_info_text:
        parts = [p.strip() for p in str(race_info_text).split(" - ")]
        if len(parts) >= 2:
            race_class, distance_m = parts[0], parts[1]
        if len(parts) >= 3:
            marks = parts[2]
    race_tab = soup.find("div", {"class": "race_tab"})
    going = course = race_name = None
    if race_tab is not None:
        cells = race_tab.select("tbody.f_fs13 tr td:nth-of-type(3)")
        if len(cells) >= 2:
            going = cells[1].get_text(strip=True)
        if len(cells) >= 3:
            course = cells[2].get_text(strip=True)
        # race_name is the 4th row, 1st column, e.g. 禮頓讓賽 / 摩理臣山讓賽.
        # It is already in the HTML the user supplied — nothing for the
        # user to provide; the old parser simply never extracted it.
        tab_rows = race_tab.find_all("tr")
        if len(tab_rows) >= 4:
            first_td = tab_rows[3].find_all(["td", "th"])
            if first_td:
                race_name = first_td[0].get_text(strip=True) or None

    rows = []
    for tr in table.find("tbody").find_all("tr"):
        tds = tr.find_all("td")
        if len(tds) < 12:
            continue
        vals = [td.get_text(strip=True) for td in tds]
        result, horse_no, horse, jockey, trainer = vals[0], vals[1], vals[2], vals[3], vals[4]
        m = re.match(r"^(.*?)\s*\((.*?)\)$", horse.replace("\xa0", " ").strip())
        horse_name, horse_code = (m.group(1).strip(), m.group(2)) if m else (horse, None)
        # 'WV' and 'WX' are HKJC result codes for withdrawn horses
        # (e.g. J176 on 2026-12-09-HV-1: result 'WV', jockey '---';
        # CK106 on 2009-12-27-ST-4: result 'WX', blank horse number
        # and jockey). A withdrawn horse may still have a declared
        # jockey in the table (e.g. J050 on 2026-06-21-ST-9, jockey
        # YML), so either code alone is sufficient evidence — do NOT
        # also require a blank jockey. Pages that use blanks instead
        # of a code leave result '' / '---'; that is withdrawn when
        # the horse number is also blank (K444 on 2026-12-29-HV-4:
        # blank result and horse number, declared jockey 田泰安) or
        # the jockey is blank / '---'.
        withdrawn = result in ("WV", "WX") or (
            result in ("", "---")
            and (horse_no in ("", "---") or jockey in ("", "---"))
        )
        rows.append(
            {
                "race_id": race_id,
                "race_date": date,
                "race_no": int(race_no),
                "venue": venue,
                "horse_id": horse_code,
                "horse_name": horse_name,
                "horse_source_ref": _link_id(tds[2], "horseid"),
                "horse_no": horse_no,
                "finish_position": (
                    None if result in ("", "---", "WV", "WX") else result
                ),
                "status": "withdrawn" if withdrawn else "completed",
                "jockey_id": _link_id(tds[3], "jockeyid"),
                "jockey_name": None if jockey in ("", "---") else jockey,
                "trainer_id": _link_id(tds[4], "trainerid"),
                "trainer_name": trainer,
                "actual_weight": vals[5],
                "horse_weight": vals[6],
                "draw": vals[7],
                "lbw": vals[8],
                "running_position_raw": vals[9],
                "finish_time_raw": vals[10],
                "win_odds_raw": vals[11],
                "race_class": race_class,
                "distance_raw": distance_m,
                "marks": marks,
                "race_name": race_name,
                "going": going,
                "course": course,
            }
        )
    df = pd.DataFrame(rows)
    return df, {"race_id": race_id, "has_result_table": True, "rows": len(df)}


# ---------------------------------------------------------------- sectional
def parse_sectional(path, date, venue=None):
    """One row per horse per race. section_4-6 are NaN for short races.
    Venue is not in the sectional filename, but it IS in the page header
    ('賽事日期: 15/11/2025, 沙田' / '跑馬地'), so it is extracted from
    the HTML when the caller does not supply it. 沙田=ST, 跑馬地=HV.
    If neither source gives a venue, race_id falls back to date+race_no
    and must be resolved before loading — never invent a venue."""
    soup = _soup(path)
    if venue is None:
        for s in soup.find_all(string=lambda t: t and "賽事日期" in t):
            if "沙田" in s:
                venue = "ST"
            elif "跑馬地" in s:
                venue = "HV"
            break
    tags = [t.get_text(strip=True) for t in soup.find_all("p", class_="bg_blue color_w font_wb")]
    frames = []
    for table in soup.find_all("table", class_="table_bd f_tac race_table"):
        data = [[c.get_text().strip() for c in r.find_all("td")] for r in table.find("tbody").find_all("tr")]
        frames.append(
            pd.DataFrame(
                data,
                columns=["finishing_order", "horse_no", "horse", "section_1", "section_2",
                         "section_3", "section_4", "section_5", "section_6", "time"],
            )
        )
    out = []
    for tag, df in zip(tags, frames):
        race_no = int(re.search(r"(\d+)", tag).group(1))
        df = df.copy()
        df["race_date"] = date
        df["race_no"] = race_no
        df["race_id"] = f"{date}-{venue}-{race_no}" if venue else f"{date}-{race_no}"
        for col in ["section_1", "section_2", "section_3", "section_4", "section_5", "section_6"]:
            df[col + "_sec"] = df[col].replace("", None).str.split("\n").str[1]
            df[col + "_sec"] = pd.to_numeric(df[col + "_sec"], errors="coerce")
        m = df["horse"].str.extract(r"^(.*?)\s*\((.*?)\)$")
        df["horse_name"] = m[0].str.strip()
        df["horse_id"] = m[1]
        out.append(df)
    if not out:
        return pd.DataFrame()
    result = pd.concat(out, ignore_index=True)
    return result[["race_date", "race_no", "race_id", "horse_id", "horse_name", "horse_no",
                   "finishing_order", "time", "section_1_sec", "section_2_sec",
                   "section_3_sec", "section_4_sec", "section_5_sec", "section_6_sec"]]


# ---------------------------------------------------------------- dividend
def parse_dividend(path):
    """One row per pool per local race, from ResultsAll.aspx.

    Fixes vs the old GCP code (which simply numbered the dividend
    tables 1, 2, 3, ... in document order):
    - Overseas races at the end of the page (e.g. 海外賽事 S3 日本,
      S4 英國) are SKIPPED, not mislabelled as local races 12/13.
      Only blocks whose heading starts '第 N 場' are local races.
    - Non-dividend rows at the end of the last local race's table
      (騎師王 / 練馬師王, dividend = '詳情') are skipped.
    - Venue comes from the js_racecard header ('沙田:' -> ST,
      '跑馬地:' -> HV), never guessed from the weekday.
    Returns (df, meta) where meta counts skipped overseas / rows.
    """
    name = Path(path).stem  # dividend_2026-05-03
    date = name.split("_", 1)[1]
    soup = _soup(path)
    venue = None
    card = soup.find("table", {"class": "f_fs12 js_racecard"})
    if card is not None:
        first = card.get_text(strip=True).split(":")[0].strip()
        venue = {"沙田": "ST", "跑馬地": "HV"}.get(first)
    rows = []
    skipped_overseas = skipped_rows = 0
    for block in soup.find_all("div", class_="margin_top15"):
        heading = block.get_text(strip=True)
        m = re.match(r"第\s*(\d+)\s*場", heading)
        if not m:
            skipped_overseas += 1
            continue
        race_no = int(m.group(1))
        table = block.find("table", class_="f_fs13 f_tac dividends")
        if table is None or table.find("tbody") is None:
            continue
        pool = None
        for tr in table.find("tbody").find_all("tr"):
            tds = [c.get_text(strip=True) for c in tr.find_all("td")]
            if len(tds) == 3:
                pool, combo, dividend = tds
            elif len(tds) == 2:
                combo, dividend = tds
            else:
                continue
            if dividend == "詳情" or pool in ("騎師王 1", "練馬師王 1", "騎師王", "練馬師王"):
                skipped_rows += 1
                continue
            rows.append(
                {
                    "race_date": date,
                    "race_no": race_no,
                    "race_id": f"{date}-{venue}-{race_no}" if venue else f"{date}-{race_no}",
                    "venue": venue,
                    "pool": pool,
                    "winning_combination": combo,
                    "dividend_raw": dividend,
                }
            )
    df = pd.DataFrame(rows, columns=["race_date", "race_no", "race_id", "venue",
                                     "pool", "winning_combination", "dividend_raw"])
    return df, {"race_date": date, "venue": venue, "rows": len(df),
                "skipped_overseas_blocks": skipped_overseas,
                "skipped_non_dividend_rows": skipped_rows}


# ---------------------------------------------------------------- horse info
def parse_horse_info(path):
    """One row per horse. Keeps trainer / rating / age (old code dropped them).

    Two page layouts exist, both handled:
    - 2022 samples (H200-H202): title 'Name (CODE)'; combined keys
      '出生地 / 馬齡'; '現時評分' + '季初評分'.
    - Live pages (verified 2026-12-11 on B385/C341/C483/D087/D090):
      title 'Name (CODE) (已退役)' for retired horses — the horse ID
      is the FIRST (CODE) group, not the last parens; separate keys
      '出生地' and '馬齡'; retired horses have no trainer / age /
      season-start rating, and '最後評分' (final rating) instead of
      '現時評分'. rating_current takes '現時評分' first, falling back
      to '最後評分' so retired horses still get a rating.
    """
    soup = _soup(path)
    table = soup.find("table", {"class": "horseProfile"})
    if table is None:
        return None
    elements = {}
    for row in table.find_all("tr"):
        cells = row.find_all("td")
        if len(cells) == 3 and cells[0].get_text(strip=True):
            elements[cells[0].get_text(strip=True)] = cells[2].get_text(strip=True)
    title = soup.find("span", class_="title_text")
    horse_id = horse_name = None
    if title:
        title_text = title.get_text(strip=True)
        # First (CODE) group: '一舖縱橫 (B385) (已退役)' -> B385.
        # The old regex took the LAST parens and returned '已退役'.
        m = re.search(r"\(([A-Z]\d+)\)", title_text)
        if m:
            horse_id = m.group(1)
            horse_name = title_text[:m.start()].strip() or None
    origin = elements.get("出生地")
    age = None
    if "馬齡" in elements:
        age = elements["馬齡"]
    elif "出生地 / 馬齡" in elements:
        origin_age = elements["出生地 / 馬齡"]
        if "/" in origin_age:
            origin, age = [p.strip() for p in origin_age.split("/", 1)]
    age = int(age) if age and str(age).isdigit() else None
    colour_gender = elements.get("毛色 / 性別", "").replace(" ", "").replace("／", "/")
    parts = colour_gender.split("/")
    colour = "/".join(parts[:-1]) if len(parts) >= 2 else None
    gender = parts[-1] if parts else None
    return {
        "horse_id": horse_id,
        "horse_name": horse_name,
        "origin_country": origin.replace(" ", "") if origin else None,
        "age": age,
        "colour": colour,
        "gender": gender,
        "import_type": elements.get("進口類別"),
        "owner": elements.get("馬主"),
        "trainer_name": elements.get("練馬師"),
        "rating_current": elements.get("現時評分") or elements.get("最後評分"),
        "rating_season_start": elements.get("季初評分"),
        "sire": elements.get("父系"),
        "dam": elements.get("母系"),
        "dams_sire": elements.get("外祖父"),
        "import_date": elements.get("進口日期"),
    }
