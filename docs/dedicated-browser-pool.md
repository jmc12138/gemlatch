# Dedicated Gemini browser pool (opt-in)

Set GEMLATCH_DEDICATED_BROWSER_POOL=1 on the gateway only when the operator explicitly dedicates that Chrome profile to Gemini work. The default is off: a shared browser still protects unowned tabs.

- Reuse existing idle Gemini landing pages first, then safely navigate an idle completed Gemini conversation back to the same account landing page; never delete the chat or change its account.
- Adopt only after the dispatch guard, target lease, exact page identity, no draft, no generation, no login/CAPTCHA/rate/approval prompt, and empty composer have been verified. A known prior task must have a matching successful durable report. Different task markers or unknown task status are preserved.
- Keep slots alive. Open a page only when no usable existing slot is available and the bounded pool has capacity; count redirected managed slots too. Wait for a hydrating landing or an occupied slot instead of repeatedly opening pages.
- Do not navigate or open a replacement to bypass a managed slot's security challenge. Human blockers stop dispatch; only an explicit resolved-blocker recovery may continue provably unsent work.
- Planning, execution, independent review, and repair use the same pool. Existing user chats in a non-dedicated browser, explicit tab URLs, and non-Gemini pages remain protected.
- Job health and tab_list expose the dedicated mode and tab readiness. A page is not a task context: each new task gets an empty conversation, keeping prior history intact for recovery.