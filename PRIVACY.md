# Privacy

*For members of the hive at apiary.wtf. Plain words, no fine print. Last changed 2026-12-29.*

Apiary sits between your coding agent and your AI accounts. Everything your
agent sends flies through it. So you deserve a straight answer to two
questions: what does Apiary see, and what does it keep?

## The short answer

**Your words fly through. Apiary only logs the trip.**

Your prompts, the replies, your code and your file names go to your AI
provider and come back. Apiary passes them along and forgets them. It never
writes them down, and nobody can read them later, the person who runs Apiary
included.

What Apiary keeps is a log of each trip. Here's what one looks like:

| One trip | |
|---|---|
| When | Today at 2:02 pm, took 38 seconds |
| From | Claude Code |
| Asked for | claude-capable |
| Sent through | your account sam@example.com, on claude-sonnet-5-5 |
| Size | 41,200 tokens in, 1,850 out |
| Tools used | edit, shell, search |
| Ended | finished normally |
| Session tag | a7f3c9e1, the start of your agent's session id |

Not on it: what you asked, what came back, your code, your file and folder
names, or your session's name. It notes the kinds of tools your agent used,
never what they did. If your provider says no, Apiary notes what kind of no
("rate limited"), not its wording.

## Who sees the trip log

- **You.** All of yours, on your dashboard. Never anyone else's.
- **The operator.** That's the one person who runs this Apiary and invited
  you. They see the same trip logs for everyone, and nothing more. Apiary
  won't let them type into your sessions or start keeping your words.
- **Nobody else.** No ads, no analytics, no trackers, no outside scripts.
  Signing in talks to Google or GitHub. Your requests go to your own AI
  providers, under their rules.

Don't just take this page's word for it: the rules that keep your words out
are in [Apiary's public code](https://github.com/antialias/apiary).

## If you use the pool

Members can share their own computers' graphics cards: a member offers a
machine to the pool on their Sources page, and another member lets a class
draw on the pool on their Classes page. Both have to say yes. Then:

- **The machine's owner can see what you send it.** A pooled request is
  served on another member's computer, so your prompt and the reply (the
  words, or the picture) pass through a machine they control. The program
  Apiary gives them doesn't write it down, but the model server it hands
  your request to is theirs, and so is the computer: either could keep it,
  and Apiary can't stop that. Turn Pool on
  only for classes whose requests you're happy for other members to see.
- **Offering a machine shows it to every member.** Its name, that it's
  yours (your name), its graphics card and whether it's busy are shown to
  every member, whether or not they use the pool.
- **Each job leaves a receipt.** It says when the job started and ended,
  which machine served it, which member's machine it was and which member
  asked, the class and model, how it ended, and how much work it took
  (pictures, pixels, steps, tokens, time; the card's time and energy if the
  machine reported them, each marked with who measured it). It also keeps a
  fingerprint of the request and of the reply, and the machine's signed
  statement of the same. A fingerprint can't be turned back into the words
  or the picture. No receipt holds the request or the reply itself.
- **Both sides see the receipt.** The member who served and the member who
  asked each see it on their Pool page, with the other's name. The operator
  sees every receipt.
- **Your own machine serving you** leaves a receipt too, which counts on
  neither side of the pool.

## If you publish web pages

Your agents can put web pages online for you. You can see them all on your
Sites page.

- **A published page is public.** Anyone with its address can open it,
  without signing in. Search engines are asked not to list it.
- **The address has your space's name in it,** the one you chose.
- **Only your own agents publish to your space,** and only you can take a page
  down, go back to an earlier version or delete it. The operator runs the
  server the files are on, so they could read them, a page you took down
  included.
- **Visits leave a trace.** The web server's visitor log notes a visitor's IP
  address and browser, as it does for visits to apiary.wtf.

## Everything Apiary keeps, and why

| What | Why | For how long |
|---|---|---|
| Your name, and the Google email or GitHub login you sign in with | So you can sign in | While you're a member |
| Your passkeys: the public half, and the name your browser gave each | So you can sign in | While you're a member |
| Your signed-in sessions, scrambled | So you stay signed in | 30 days |
| Each machine's name (usually its hostname) and when it last checked in | So you can see your machines and cut one off | While you're a member |
| For a computer that serves models: the models it offers; its system (like "linux amd64"); its graphics cards' names, memory and driver version; the version of the program Apiary gives it; how many jobs it takes at once and how many it has in flight; when it last served; whether it's there or busy and why; whether it's offered to the pool; and the key it signs receipts with | To send requests to it, and so you can see it | While you're a member |
| Receipts of jobs machines served (see "If you use the pool") | So each side can see what it served and drew | For good, for now |
| Your AI accounts' keys and sign-ins, locked | To send your requests | Until you disconnect that account |
| What each provider says about your account: its email, plan, limits and usage | To pick an account with room to spare | Until you disconnect that account |
| The web pages your agents published, the last five versions of each, and which agent or session published them | To show them, and so you can go back | Until you delete them |
| Who changed your settings, what changed, and when | So nothing changes behind your back | While you're a member |
| The trip log | Your usage page, and fixing problems | 30 days |
| Your AI accounts' emails, in the server's logs and usage charts | Fixing problems | Logs roll over as they fill; charts last 90 days |
| Your IP address and browser or app, each time you visit apiary.wtf | The web server's visitor log | 90 days |
| The invite you joined with, under the name the operator gave you | To remember who was invited | For good |
| Backups of the above | So a broken disk doesn't lose your setup | Until they expire; database backups last 14 days |

## Good to know

- **Your keys are locked, and the server holds the key.** Apiary has to use
  your accounts to send your requests, so the server can unlock them. One key
  locks every member's. No page or log ever shows them, but whoever runs the
  server could unlock them. Connect accounts you're happy to trust the
  operator with.
- **Your AI accounts' emails show up for the operator.** They're in the
  server's logs and usage charts.
- **Your agent's session id passes through.** Apiary reads it to keep a
  session on one account. The trip log keeps its first 8 characters, and the
  server's logs a few more. To tell your conversations apart, it also keeps a
  short scrambled tag made from the session and how each conversation began.
  The tag can't be turned back into words.
- **The live view shows a bit more, and saves none of it.** While a request
  runs, the live view also shows which of your machines sent it, the platform,
  the effort asked for and the request's size. That lives in memory only.
- **Your IP address stays out of the trip log.** Your agent's requests don't
  record it. Only visits to apiary.wtf do, in the web server's visitor log.

## Leaving

There's no button yet. Ask the operator, and right away:

- your AI accounts' keys, and everything about those accounts, are deleted;
- your sign-ins and passkeys are deleted;
- the web pages you published go offline and are deleted;
- your name, your email and your machines' names are wiped;
- your machines are forgotten, and stop serving anyone.

What stays is a note that you were a member, under the name the operator gave
your invite, and the receipts of pool jobs, which name members and machines by
an id, not a name. The rest fades on its own: trip logs within 30 days, logs and
charts within 90, database backups within 14.

## On the waitlist?

If you signed up on apiary.wtf before you were invited, Apiary kept what you
typed into the form, and a scrambled bit of your IP address to spot repeat
sign-ups. Ask and it's gone.

## If this page is ever wrong

This page says what the code does. If the two ever disagree, that's a bug:
tell the operator. Every change to this page is in Apiary's public code
history.
