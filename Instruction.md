We found the likely FINAL root cause of the empty dashboard issue.

==================================================
ROOT CAUSE
==========

Dashboard filters Mongo using:

query = {"search_keyword": current_keyword}

inside:
socialpulse/dashboard/app.py

BUT documents inserted by stream_processor often contain:

search_keyword = topic

instead of the ORIGINAL USER SEARCH KEYWORD.

Example mismatch:

User searched:
"VinFast"

AI enrichment later generated:
topic = "EVs"

Document stored:
{
"topic": "EVs",
"search_keyword": "EVs"
}

Dashboard query:
{
"search_keyword": "VinFast"
}

Result:
NO MATCH
/api/latest returns []

==================================================
TASK
====

Ensure ORIGINAL SEARCH KEYWORD propagates end-to-end.

==================================================
REQUIRED FIXES
==============

==================================================

1. Fix rss_collector Kafka payload
   ==================================================

Inside:
socialpulse/collectors/rss_collector.py

When sending Kafka message:

producer.send(...)

ensure payload ALWAYS includes:

"search_keyword": keyword

where:
keyword = current live user search keyword

Example:

producer.send(topic, {
"title": title,
"url": url,
"content": content,
"topic": detected_topic,
"search_keyword": keyword
})

==================================================
2. Fix stream_processor fallback logic
======================================

Inside:
socialpulse/processing/stream_processor.py

Current code:

"search_keyword": msg.get("search_keyword") or topic

This is dangerous because it falls back to AI topic.

Replace with safer logic:

search_keyword = (
msg.get("search_keyword")
or msg.get("keyword")
or "unknown"
)

Then:

"search_keyword": search_keyword

DO NOT fallback to AI topic.

==================================================
3. Add observability logging
============================

Before Mongo insert:

logger.info(
"SEARCH KEYWORD FLOW | msg.search_keyword=%s final.search_keyword=%s topic=%s",
msg.get("search_keyword"),
search_keyword,
topic,
)

==================================================
4. Verify dashboard filtering
=============================

Inside /api/latest add logging:

app.logger.info(
"LATEST QUERY keyword=%s query=%s",
kw,
query,
)

==================================================
5. Verify Mongo documents
=========================

Inserted docs should now contain:

{
"search_keyword": "VinFast"
}

NOT:
{
"search_keyword": "EVs"
}

==================================================
6. Expected final behavior
==========================

User searches:
VinFast

Collector sends:
"search_keyword": "VinFast"

Mongo stores:
"search_keyword": "VinFast"

Dashboard query:
{"search_keyword": "VinFast"}

Result:
articles appear correctly.

==================================================
TESTING
=======

1. Start run_local.bat

2. Search:
   VinFast

3. Verify logs:
   SEARCH KEYWORD FLOW ...

4. Open:
   http://127.0.0.1:5000/api/latest

Expected:
non-empty JSON array.

5. Dashboard should auto-render articles.
