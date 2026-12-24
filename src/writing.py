"""Writing subcommands — messages, reactions, and thread creation."""

import argparse
import os
import re
import sys

from src import api
from src.payload import read_stdin_text, reject_inline_text, validate_message_length
from src.resolve import describe_destination, resolve_guild, resolve_channel

FORUM_REQUIRES_TAG = 1 << 4


def _validate_files(file_paths):
    """Validate that all file paths exist and are readable."""
    for fp in file_paths:
        if not os.path.isfile(fp):
            raise RuntimeError(f"File not found: {fp}")
    return file_paths


def _resolve_mentions(text, guild_id=None):
    """Replace @username with <@user_id> in outgoing messages.

    Checks notify config labels first (no API call), then tries guild
    member search for server channels. Skips @everyone, @here,
    already-resolved mentions like <@123>, email addresses and URLs. A
    mention that can't be resolved is sent as literal text (no ping) with
    a warning on stderr.
    """
    if not text or "@" not in text:
        return text

    # Build name → user_id map from notify config.
    # Maps usernames, label names, and display names — all case-insensitive.
    # Ambiguous names (shared by multiple users) are removed.
    known = {}
    _seen = {}  # lowercase name → user_id (to detect conflicts)
    try:
        from src.notify import get_labels
        for user_id, entry in get_labels().items():
            if not isinstance(entry, dict):
                continue
            names = []
            if entry.get("username"):
                names.append(entry["username"])
            if entry.get("name"):
                names.append(entry["name"])
            if entry.get("display_name"):
                names.append(entry["display_name"])
            if entry.get("global_name"):
                names.append(entry["global_name"])
            for name in names:
                key = name.lower()
                if key in _seen:
                    if _seen[key] != user_id:
                        # Conflict — two users share this name; remove it
                        known.pop(key, None)
                        _seen[key] = None  # mark as conflicted
                else:
                    _seen[key] = user_id
                    known[key] = user_id
    except Exception:
        pass

    unresolved = []

    def replacer(match):
        mention = match.group("mention")
        if mention.lower() in ("everyone", "here"):
            return match.group(0)  # leave @everyone/@here as-is

        # Check known users first (from notify config)
        uid = known.get(mention.lower())
        if uid:
            return f"<@{uid}>"

        # Try guild member search for server channels
        if guild_id:
            try:
                members = api.search_guild_members(guild_id, mention, limit=5)
                for member in members:
                    user = member.get("user", member)
                    nick = member.get("nick") or ""
                    uname = user.get("username") or ""
                    global_name = user.get("global_name") or ""
                    if mention.lower() in (
                        uname.lower(), global_name.lower(), nick.lower(),
                    ):
                        return f"<@{user['id']}>"
            except Exception:
                pass

        unresolved.append(mention)
        return match.group(0)

    # URLs and email addresses are matched first and left untouched; a
    # mention is @name at a word start (nothing alphanumeric before the @).
    def scan(match):
        if match.group("mention") is None:
            return match.group(0)
        return replacer(match)

    result = re.sub(
        r"(?P<skip>https?://[^\s<>]+|[\w.+%-]+@[\w-]+(?:\.[\w-]+)+)"
        r"|(?<![<\w])@(?P<mention>[\w.]{2,32})(?![\w.])",
        scan, text,
    )

    if unresolved:
        names = ", ".join(f"@{n}" for n in unresolved)
        print(
            f"Warning: could not resolve mention(s): {names}; sent as plain "
            f"text without pinging (not found in notify.json labels or guild member search)",
            file=sys.stderr,
        )

    return result


def send(argv):
    p = argparse.ArgumentParser(
        allow_abbrev=False,
        prog="discord send",
        description="Send a message. Message text is read exactly from stdin.",
        epilog="Inline message arguments are not accepted. Stdin is optional only for file-only messages.",
    )
    p.add_argument("channel", help="Channel name or ID")
    p.add_argument("inline_text", nargs="*", help=argparse.SUPPRESS)
    p.add_argument("-g", "--guild", "--server", dest="guild", help="Server (required if using channel name)")
    p.add_argument("--reply", help="Message ID to reply to")
    p.add_argument("-f", "--file", action="extend", nargs="+", dest="files", metavar="PATH", help="File(s) to attach")
    args = p.parse_args(argv)

    reject_inline_text(p, args.inline_text, label="message text")
    text = read_stdin_text(p, label="message text", required=not args.files)

    guild_id = g = None
    if args.guild:
        g = resolve_guild(args.guild)
        guild_id = g["id"]
    ch = resolve_channel(args.channel, guild_id)

    text = _resolve_mentions(text, guild_id)
    validate_message_length(p, text, label="message text")

    if args.files:
        _validate_files(args.files)
        data = api.send_message_with_files(
            ch["id"], args.files, content=text, reply_to=args.reply,
        )
    else:
        data = api.send_message(ch["id"], text, reply_to=args.reply)
    print(f"Sent to {describe_destination(ch, g)}. Message ID: {data['id']}")


def reply(argv):
    p = argparse.ArgumentParser(
        allow_abbrev=False,
        prog="discord reply",
        description="Reply to a message. Reply text is read exactly from stdin.",
        epilog="Inline reply arguments are not accepted. Stdin is optional only for file-only replies.",
    )
    p.add_argument("channel", help="Channel name or ID")
    p.add_argument("message", help="Message ID to reply to")
    p.add_argument("inline_text", nargs="*", help=argparse.SUPPRESS)
    p.add_argument("-g", "--guild", "--server", dest="guild", help="Server (required if using channel name)")
    p.add_argument("-f", "--file", action="extend", nargs="+", dest="files", metavar="PATH", help="File(s) to attach")
    args = p.parse_args(argv)

    reject_inline_text(p, args.inline_text, label="reply text")
    text = read_stdin_text(p, label="reply text", required=not args.files)

    guild_id = g = None
    if args.guild:
        g = resolve_guild(args.guild)
        guild_id = g["id"]
    ch = resolve_channel(args.channel, guild_id)

    text = _resolve_mentions(text, guild_id)
    validate_message_length(p, text, label="reply text")

    if args.files:
        _validate_files(args.files)
        data = api.send_message_with_files(
            ch["id"], args.files, content=text, reply_to=args.message,
        )
    else:
        data = api.send_message(ch["id"], text, reply_to=args.message)
    print(f"Replied to {args.message} in {describe_destination(ch, g)}. Message ID: {data['id']}")


def _edit_attachments(parser, channel_id, message_id, remove, files):
    """Drop attachments (1-based numbers, or all) from a message and add new files."""
    from src.downloading import _fetch_message
    _validate_files(files)
    msg = _fetch_message(channel_id, message_id)
    attachments = msg.get("attachments") or []

    drop = set()
    if remove is not None:
        if not attachments:
            raise RuntimeError(f"Message {message_id} has no attachments.")
        if remove == "all":
            drop = set(range(1, len(attachments) + 1))
        else:
            try:
                drop = {int(n) for n in remove.split(",")}
            except ValueError:
                parser.error("--remove-attachment takes 'all' or 1-based numbers like 2 or 1,3")
            if min(drop) < 1 or max(drop) > len(attachments):
                parser.error(f"--remove-attachment numbers must be between 1 and {len(attachments)}")

    keep = [a["id"] for i, a in enumerate(attachments, 1) if i not in drop]
    if not keep and not files and not msg.get("content"):
        raise RuntimeError(
            "Nothing would be left of this message, which Discord refuses. "
            "Use `discord delete` instead."
        )
    data = api.set_attachments(channel_id, message_id, keep, files)
    now = ", ".join(a.get("filename", "?") for a in data.get("attachments") or []) or "none"
    print(f"Edited message {message_id} in channel {channel_id}. Attachments now: {now}.")


def edit(argv):
    p = argparse.ArgumentParser(
        allow_abbrev=False,
        prog="discord edit",
        description="Edit a message. Replacement text is read exactly from stdin.",
        epilog=(
            "Inline replacement-text arguments are not accepted; stdin is required, "
            "except with --remove-attachment or --attach, which keep the text and ignore stdin. "
            "Give both to swap a file."
        ),
    )
    p.add_argument("channel", help="Channel ID")
    p.add_argument("message", help="Message ID")
    p.add_argument("inline_text", nargs="*", help=argparse.SUPPRESS)
    p.add_argument("--remove-attachment", metavar="N[,N]|all", help="Remove these attachments (1-based) from the message")
    p.add_argument("--attach", metavar="FILE", action="append", default=[], help="Add a file to the message (repeatable)")
    args = p.parse_args(argv)

    reject_inline_text(p, args.inline_text, label="replacement text")
    if args.remove_attachment is not None or args.attach:
        _edit_attachments(p, args.channel, args.message, args.remove_attachment, args.attach)
        return
    text = read_stdin_text(p, label="replacement text")
    validate_message_length(p, text, label="replacement text")
    api.edit_message(args.channel, args.message, text)
    print(f"Edited message {args.message} in channel {args.channel}.")


def delete(argv):
    p = argparse.ArgumentParser(allow_abbrev=False, prog="discord delete", description="Delete a message.")
    p.add_argument("channel", help="Channel ID")
    p.add_argument("message", help="Message ID")
    args = p.parse_args(argv)

    api.delete_message(args.channel, args.message)
    print(f"Deleted message {args.message} in channel {args.channel}.")


def react(argv):
    p = argparse.ArgumentParser(allow_abbrev=False, prog="discord react", description="React to a message.")
    p.add_argument("channel", help="Channel ID")
    p.add_argument("message", help="Message ID")
    p.add_argument("emoji", help="Emoji (e.g. 👍 or custom_name:123456)")
    args = p.parse_args(argv)

    api.add_reaction(args.channel, args.message, args.emoji)
    print(f"Reacted {args.emoji} to message {args.message} in channel {args.channel}.")


def unreact(argv):
    p = argparse.ArgumentParser(allow_abbrev=False, prog="discord unreact", description="Remove a reaction.")
    p.add_argument("channel", help="Channel ID")
    p.add_argument("message", help="Message ID")
    p.add_argument("emoji", help="Emoji to remove")
    args = p.parse_args(argv)

    api.remove_reaction(args.channel, args.message, args.emoji)
    print(f"Removed {args.emoji} from message {args.message} in channel {args.channel}.")


def _forum_tags(parser, channel, names):
    """Tag IDs for the names given, refusing any the forum doesn't have."""
    available = channel.get("available_tags") or []
    by_name = {tag["name"].lower(): tag["id"] for tag in available}
    listing = ", ".join(tag["name"] for tag in available) or "none"
    unknown = [name for name in names if name.lower() not in by_name]
    if unknown:
        parser.error(f"no such tag: {', '.join(unknown)} (this forum has: {listing})")
    if channel.get("flags", 0) & FORUM_REQUIRES_TAG and not names:
        parser.error(f"this forum requires a tag; use --tag (it has: {listing})")
    return [by_name[name.lower()] for name in names]


def post(argv):
    p = argparse.ArgumentParser(
        allow_abbrev=False,
        prog="discord post",
        description="Start a post in a forum channel. The post's text is read exactly from stdin.",
        epilog="Inline text is not accepted. Stdin is optional only with --file. Reply in the post "
               "with `discord send THREAD_ID`.",
    )
    p.add_argument("channel", help="Forum channel name or ID")
    p.add_argument("title", help="Post title (1-100 characters)")
    p.add_argument("inline_text", nargs="*", help=argparse.SUPPRESS)
    p.add_argument("-g", "--guild", "--server", dest="guild", help="Server (required if using a channel name)")
    p.add_argument("--tag", action="append", dest="tags", default=[], metavar="NAME",
                   help="Tag to apply, by name; repeatable")
    p.add_argument("-f", "--file", action="extend", nargs="+", dest="files", metavar="PATH",
                   help="File(s) to attach; the first image becomes the post's thumbnail")
    args = p.parse_args(argv)

    reject_inline_text(p, args.inline_text, label="post text")
    if not 1 <= len(args.title) <= 100:
        p.error("post title must be between 1 and 100 characters")
    text = read_stdin_text(p, label="post text", required=not args.files)

    g = resolve_guild(args.guild) if args.guild else None
    channel = resolve_channel(args.channel, g["id"] if g else None)
    if channel.get("type") != 15:
        p.error("posts can only be started in a forum channel; use discord send or discord thread")
    tag_ids = _forum_tags(p, channel, args.tags)
    guild_id = channel.get("guild_id") or (g["id"] if g else None)

    text = _resolve_mentions(text, guild_id)
    validate_message_length(p, text, label="post text")
    if args.files:
        _validate_files(args.files)
    result = api.create_forum_post(channel["id"], args.title, text, file_paths=args.files, applied_tags=tag_ids)

    print(f"Posted \"{result.get('name') or args.title}\" in #{channel.get('name', channel['id'])}. Thread ID: {result['id']}")
    if guild_id:
        print(f"https://discord.com/channels/{guild_id}/{result['id']}")


def thread(argv):
    p = argparse.ArgumentParser(
        allow_abbrev=False,
        prog="discord thread",
        description="Create a Discord thread.",
    )
    sub = p.add_subparsers(dest="action", required=True)
    create = sub.add_parser("create", allow_abbrev=False, help="Create a thread in a server channel")
    create.add_argument("channel", help="Parent channel name or ID")
    create.add_argument("name", help="Thread name (1-100 characters)")
    create.add_argument(
        "-g", "--guild", "--server", dest="guild",
        help="Server (required if using a channel name)",
    )
    create.add_argument(
        "--message",
        help="Message ID to anchor the thread to (creates a public thread)",
    )
    create.add_argument(
        "--private", action="store_true",
        help="Create a private thread (not valid with --message)",
    )
    create.add_argument(
        "--auto-archive", type=int, choices=(60, 1440, 4320, 10080),
        default=1440, metavar="MINUTES",
        help="Archive after inactivity: 60, 1440, 4320, or 10080 (default: 1440)",
    )
    create.add_argument(
        "--slowmode", type=int, default=0, metavar="SECONDS",
        help="Per-user message cooldown from 0 to 21600 seconds (default: 0)",
    )
    create.add_argument(
        "--not-invitable", action="store_true",
        help="For a private thread, prevent non-moderators from inviting others",
    )
    args = p.parse_args(argv)

    if not 1 <= len(args.name) <= 100:
        p.error("thread name must be between 1 and 100 characters")
    if not 0 <= args.slowmode <= 21600:
        p.error("--slowmode must be between 0 and 21600 seconds")
    if args.private and args.message:
        p.error("--private cannot be combined with --message")
    if args.not_invitable and not args.private:
        p.error("--not-invitable requires --private")

    guild_id = None
    if args.guild:
        guild_id = resolve_guild(args.guild)["id"]
    channel = resolve_channel(args.channel, guild_id)
    channel_type = channel.get("type")
    allowed_parent_types = (0, 5) if args.message else (0,)
    if channel_type is not None and channel_type not in allowed_parent_types:
        if channel_type in (15, 16):
            p.error("forum and media channels take posts, not threads; use discord post")
        p.error("threads can only be created in a compatible server text channel")
    result = api.create_thread(
        channel["id"],
        args.name,
        message_id=args.message,
        auto_archive_duration=args.auto_archive,
        thread_type=12 if args.private else 11,
        invitable=not args.not_invitable,
        rate_limit_per_user=args.slowmode,
    )

    thread_id = result["id"]
    thread_name = result.get("name") or args.name
    result_guild_id = result.get("guild_id") or guild_id
    print(f"Created thread #{thread_name}. Thread ID: {thread_id}")
    if result_guild_id:
        print(f"https://discord.com/channels/{result_guild_id}/{thread_id}")


_ALIASES = {
    "del": "delete",
}

_COMMANDS = {
    "send": send,
    "reply": reply,
    "edit": edit,
    "delete": delete,
    "react": react,
    "unreact": unreact,
    "thread": thread,
    "post": post,
}


def dispatch(cmd, argv):
    """Dispatch writing subcommands, resolving aliases."""
    canonical = _ALIASES.get(cmd, cmd)
    fn = _COMMANDS.get(canonical)
    if fn is None:
        raise RuntimeError(f"Unknown writing command: {cmd}")
    fn(argv)
