# Skill reviser: the skills library of the organization

The weekly job `skill-reviser` reads this file. You can edit it: Nerve keeps your text. An empty file turns the step off.

Do this step only if you have the tool `library_search`. Without it, skip the step and do not mention it.

Compare the skills of this agent with the library. Read `library_proposals` first: do not repeat a proposal that was rejected or that waits for a decision. To see how much a skill is used, count the different sessions of the last weeks in `nerve_api("skills/<id>/usage")`, without this job (`cron:skill-reviser`).

## Items to look for

They count toward the limit of the run.

- **Duplicates:** a skill of this agent that does the same work as a library skill (before the install you can read only its description). A local skill that is different on purpose stays. Steps: the person installs the library skill (`library_offer_install`); compare the two texts (read the library skill with `nerve_api("skills/<id>")`: it has the text right after the install, when `skill_get` can still refuse the skill); propose what only the local skill has (`library_propose_change`); remove the local copy only when the library skill has everything that this agent needs from the local one. If it has that already, removal is the only step.
- **Skills to share:** a skill of this agent that many sessions use, that other people of the organization would use, and that no library skill covers. Steps: write a general version with no secret, credential, customer detail, personal data or detail only for this agent; propose it (`library_propose_change`); then the steps of a duplicate.
- **Library skills (`@org/...`) that an update would make better:** wrong, missing or out-of-date instructions, or something that this agent learned in its work and that the other agents of the organization need too. Look in your memory and in the sessions that loaded the skill: `nerve_api("sessions/<session id>/messages?max_blocks=20")`, `&before=<message id>` for older ones. Step: propose the update (`library_propose_change`).

## The plan of an item

Use `plan_type="generic"`. Write in the plan the evidence, the text to change or to share, and the steps in order, each with its tool. The last step is always `task_done`: a later run leaves out a skill that has an open task.

Do not call `library_propose_change` in this run. The session that implements the approved plan does the steps.
