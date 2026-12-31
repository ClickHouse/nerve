# Skill extractor: the skills library of the organization

The daily job `skill-extractor` reads this file. You can edit it: Nerve keeps your text. An empty file turns the step off.

Do this step only if you have the tool `library_search`. Without it, skip the step and do not mention it.

Before you propose a new skill, search the library for a skill that does the same work. Use a few words of the work, then other words. Before the install you can read only the description of a skill.

- **A library skill does the work, and it is not on this agent:** offer it with `library_offer_install`. In `reason`, say which repeated work it is for. The offer waits for the person on the Notifications page. It is the one proposal of this run: create no task and no plan for it, and send no other notification.
- **A library skill does the work, and it is on this agent, or the result says that it is not offered again:** the work needs no new skill. Go on with the next candidate.
- **No library skill does the work:** propose a new skill.
