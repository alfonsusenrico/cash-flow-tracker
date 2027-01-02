# Design

## Cause
Each refresh starts one background job per row, and the jobs share one lock, so N items take N requests in a row. Checks of an open question back off to 12 hours. `EveningReminderWorker` counts stored rows and makes no request.

## Decisions

1. **One request for every open item,** questions and rows under review together. The results go through the code that handles a single result, so alerts, answers and deleted rows behave as today, and the list changes once.
2. **The reminder checks first and then counts.** It waits at most 10 seconds. Offline it counts the stored list, because a reminder that may be outdated is better than none.
3. **The hourly work that already talks to the server also checks open items.** It replaces the steps longer than an hour. The steps at 2, 10 and 30 minutes stay for answers given soon after a payment.
4. **Opening the app waits up to 3 seconds** before showing questions, then shows the stored ones and updates them. An item the owner is answering is never taken away while they type: its card says that it was settled on the web.
5. **No push service.** It would be immediate, but it needs Google's messaging service, its keys on the server and a new dependency. An hourly check plus a check before every reminder removes the annoyance. It can be added later if an hour is too slow.
6. **An older server** answers 404 or 405, and the phone then checks items one at a time as today.

## Failure behaviour
A failed check changes no row. Missing ids are handled like today's 404.

## Rollback
None needed on the server. Settings and stored rows keep their form.
