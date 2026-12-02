# Report answers on the full real dataset

Run `20261201T234136_s801` (experiment `g9_full`): all 67,808 real events replayed once on YARN; `reconcile.py` **PASS 69/69** (`docs/evidence/reconcile_full.txt`). Product views: **18,305** (crawlers 7,483 = 40.9%, humans 10,822).

#### All traffic (course-literal)

**1. Top 10 products**

| # | product_id | name | views |
|---|---|---|---|
| 1 | 90736 | Verlobungsring Gratia | 298 |
| 2 | 90940 | Anillo de compromiso Bridal Rise 0.5crt | 216 |
| 3 | 99316 | Bague de Mariage Sense Muse 4 mm | 179 |
| 4 | 92790 | Bague de Mariage Classic Choice 3 mm | 141 |
| 5 | 98267 | Bague pour femme Linderoth | 136 |
| 6 | 103324 | Engagement Ring Zanyria | 114 |
| 7 | 85809 | Damen anhänger Maria | 89 |
| 8 | 98670 | Anillo de boda Pure Love 3 mm | 76 |
| 9 | 89607 | Pánsky prsteň Ramses | 71 |
| 10 | 98080 | Wedding Ring White Innocence 4 mm | 70 |

**2. Top 10 countries**

| # | country | views |
|---|---|---|
| 1 | US United States of America | 5,816 |
| 2 | SE Sweden | 2,018 |
| 3 | DE Germany | 1,808 |
| 4 | FR France | 683 |
| 5 | AU Australia | 594 |
| 6 | TR Turkiye | 589 |
| 7 | GB United Kingdom of Great Britain and Northern Ireland | 547 |
| 8 | IT Italy | 547 |
| 9 | IE Ireland | 495 |
| 10 | ES Spain | 479 |

**3. Top 5 referrers**

| # | referrer_url | views |
|---|---|---|
| 1 | https://www.facebook.com/ | 7,378 |
| 2 | (direct) | 2,235 |
| 3 | https://www.google.com/ | 571 |
| 4 | https://tpc.googlesyndication.com/safeframe/1-0-37/html/container.html | 325 |
| 5 | https://googleads.g.doubleclick.net/pagead/ads | 106 |

**4. Stores for one country (example: DE)**: store 6: 1,636, store 1: 108, store 45: 15, store 7: 12, store 11: 7, store 17: 5 …

**5. Hourly views of the top product 90736** (local hours, +07): 23:00 → 298

**6. Browser / OS** (sum over the day's hours; hourly detail in the dashboard): browsers FacebookBot 7,375, Chrome Mobile 3,192, Chrome 2,429, Mobile Safari 2,316, Samsung Internet 947; OS Other 7,387, Android 4,514, Windows 2,882, iOS 2,743, Mac OS X 718

#### Humans only (dashboard default)

**1. Top 10 products**

| # | product_id | name | views |
|---|---|---|---|
| 1 | 90736 | Verlobungsring Gratia | 167 |
| 2 | 90940 | Anillo de compromiso Bridal Rise 0.5crt | 133 |
| 3 | 99316 | Bague de Mariage Sense Muse 4 mm | 130 |
| 4 | 92790 | Bague de Mariage Classic Choice 3 mm | 99 |
| 5 | 98267 | Bague pour femme Linderoth | 88 |
| 6 | 103324 | Engagement Ring Zanyria | 80 |
| 7 | 98670 | Anillo de boda Pure Love 3 mm | 58 |
| 8 | 90742 | Glamira Ringen Gaby | 52 |
| 9 | 85809 | Damen anhänger Maria | 50 |
| 10 | 97845 | Anello di fidanzamento Alonnisos | 50 |

**2. Top 10 countries**

| # | country | views |
|---|---|---|
| 1 | DE Germany | 1,808 |
| 2 | FR France | 683 |
| 3 | AU Australia | 594 |
| 4 | TR Turkiye | 589 |
| 5 | GB United Kingdom of Great Britain and Northern Ireland | 547 |
| 6 | IT Italy | 547 |
| 7 | SE Sweden | 545 |
| 8 | ES Spain | 479 |
| 9 | PL Poland | 377 |
| 10 | NL Netherlands (Kingdom of the) | 345 |

**3. Top 5 referrers**

| # | referrer_url | views |
|---|---|---|
| 1 | (direct) | 2,147 |
| 2 | https://www.google.com/ | 571 |
| 3 | https://tpc.googlesyndication.com/safeframe/1-0-37/html/container.html | 325 |
| 4 | https://googleads.g.doubleclick.net/pagead/ads | 106 |
| 5 | https://googleads.g.doubleclick.net/pagead/render_post_ads_v1.html | 79 |

**4. Stores for one country (example: DE)**: store 6: 1,636, store 1: 108, store 45: 15, store 7: 12, store 11: 7, store 17: 5 …

**5. Hourly views of the top product 90736** (local hours, +07): 23:00 → 167

**6. Browser / OS** (sum over the day's hours; hourly detail in the dashboard): browsers Chrome Mobile 3,192, Chrome 2,429, Mobile Safari 2,316, Samsung Internet 947, Firefox 525; OS Android 4,514, Windows 2,804, iOS 2,743, Mac OS X 718, Linux 18

**How to read the two variants:** Facebook's link-preview crawler (FacebookBot, served from US and Swedish data centres) produces most crawler views. With crawlers included, the US and Sweden lead report 2, `facebook.com` leads report 3, and "FacebookBot" / OS "Other" lead report 6. Humans only shows actual shopper behaviour. Both are correct answers to different questions; the dashboard defaults to humans and states the crawler share.
