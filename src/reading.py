"""Reading subcommands — guilds, channels, messages, DMs, search, etc."""

import argparse
import os
import sys

from src import api
from src import format as fmt
from src.payload import read_stdin_text, reject_inline_text, validate_message_length
from src.resolve import describe_destination, resolve_guild, resolve_channel, resolve_dm


def guilds(argv):
    p = argparse.ArgumentParser(allow_abbrev=False, prog="discord guilds", description="List your servers.")
    p.parse_args(argv)
    data = api.get_guilds()
    print(fmt.format_guilds(data))


def guild(argv):
    p = argparse.ArgumentParser(allow_abbrev=False, prog="discord guild", description="Show server details.")
    p.add_argument("target", help="Server name or ID")
    args = p.parse_args(argv)
    g = resolve_guild(args.target)
    data = api.get_guild(g["id"])
    print(fmt.format_guild_detail(data))


def channels(argv):
    p = argparse.ArgumentParser(allow_abbrev=False, prog="discord channels", description="List channels in a server.")
    p.add_argument("server", help="Server name or ID")
    args = p.parse_args(argv)
    g = resolve_guild(args.server)
    data = api.get_guild_channels(g["id"])
    print(fmt.format_channels(data))


def messages(argv):
    p = argparse.ArgumentParser(allow_abbrev=False, prog="discord messages", description="Read messages from a channel.")
    p.add_argument("channel", help="Channel name or ID")
    p.add_argument("-g", "--guild", "--server", dest="guild", help="Server name or ID (required if using channel name)")
    p.add_argument("-n", "--limit", type=int, default=20, help="Number of messages (default: 20)")
    p.add_argument("--before", help="Get messages before this message ID")
    p.add_argument("--after", help="Get messages after this message ID")
    args = p.parse_args(argv)

    guild_id = None
    if args.guild:
        g = resolve_guild(args.guild)
        guild_id = g["id"]
    ch = resolve_channel(args.channel, guild_id)

    data = api.get_messages(ch["id"], limit=args.limit, before=args.before, after=args.after)
    if not data:
        print("  No messages.")
    else:
        print(fmt.format_messages(data))


def dms(argv):
    p = argparse.ArgumentParser(allow_abbrev=False, prog="discord dms", description="List DM conversations.")
    p.parse_args(argv)
    data = api.get_dm_channels()
    print(fmt.format_dms(data))


def dm(argv):
    p = argparse.ArgumentParser(
        allow_abbrev=False,
        prog="discord dm",
        description="Read DMs, or send with --send and message text on stdin.",
        epilog="Inline --send values are not accepted. Stdin is optional only for file-only DMs.",
    )
    p.add_argument("target", help="Username or DM channel ID")
    p.add_argument("inline_text", nargs="*", help=argparse.SUPPRESS)
    p.add_argument("-n", "--limit", type=int, default=20, help="Number of messages")
    p.add_argument("--send", action="store_true",
                   help="Send a DM; message text is read exactly from stdin")
    p.add_argument("-f", "--file", action="extend", nargs="+", dest="files", metavar="PATH",
                   help="File(s) to attach (requires --send)")
    p.add_argument("--before", help="Get messages before this message ID")
    args = p.parse_args(argv)

    if args.inline_text:
        if args.send:
            reject_inline_text(p, args.inline_text, label="DM text")
        p.error("to send DM text, use --send and provide the text via stdin")
    if args.files and not args.send:
        p.error("--file requires --send")

    text = None
    if args.send:
        text = read_stdin_text(p, label="DM text", required=not args.files)

    d = resolve_dm(args.target)
    channel_id = d["id"]

    if args.send:
        if text:
            from src.writing import _resolve_mentions
            text = _resolve_mentions(text)
        validate_message_length(p, text, label="DM text")
        if args.files:
            for fp in args.files:
                if not os.path.isfile(fp):
                    raise RuntimeError(f"File not found: {fp}")
            data = api.send_message_with_files(channel_id, args.files, content=text)
        else:
            data = api.send_message(channel_id, text)
        print(f"Sent to {describe_destination(d)}. Message ID: {data['id']}")
        return

    data = api.get_messages(channel_id, limit=args.limit, before=args.before)
    if not data:
        print("  No messages.")
    else:
        print(fmt.format_messages(data))


def search(argv):
    p = argparse.ArgumentParser(allow_abbrev=False, prog="discord search", description="Search messages.")
    p.add_argument("query", help="Search query")
    p.add_argument("-g", "--guild", "--server", dest="guild", help="Server to search in")
    p.add_argument("-c", "--channel", help="Channel to search in")
    p.add_argument("-n", "--limit", type=int, default=25, help="Max results")
    args = p.parse_args(argv)

    if args.guild:
        g = resolve_guild(args.guild)
        fetch = lambda limit, offset: api.search_guild(
            g["id"], content=args.query, channel_id=args.channel, limit=limit, offset=offset)
    elif args.channel:
        fetch = lambda limit, offset: api.search_channel(
            args.channel, content=args.query, limit=limit, offset=offset)
    else:
        raise RuntimeError(
            "Search requires --guild/-g or --channel/-c. "
            "Example: discord search 'hello' -g 'My Server'"
        )
    print(fmt.format_search_results(_search_pages(fetch, args.limit)))


SEARCH_PAGE = 25  # Discord rejects search limits above 25 with HTTP 400


def _search_pages(fetch, limit):
    """Fetch up to `limit` search hits, paging by offset in Discord's 25-hit pages."""
    limit = max(1, limit)
    data = fetch(min(limit, SEARCH_PAGE), 0)
    groups = list(data.get("messages", []))
    while len(groups) < limit:
        page = fetch(min(limit - len(groups), SEARCH_PAGE), len(groups))
        more = page.get("messages", [])
        if not more:
            break
        groups.extend(more)
        if len(groups) >= page.get("total_results", 0):
            break
    data["messages"] = groups[:limit]
    return data


def pins(argv):
    p = argparse.ArgumentParser(allow_abbrev=False, prog="discord pins", description="Get pinned messages.")
    p.add_argument("channel", help="Channel ID")
    args = p.parse_args(argv)

    data = api.get_pins(args.channel)
    if not data:
        print("  No pinned messages.")
    else:
        print(fmt.format_messages(data, reverse=False))


def threads(argv):
    p = argparse.ArgumentParser(
        allow_abbrev=False, prog="discord threads",
        description="List active threads in a channel or forum, or with --all in every channel of a server.",
    )
    p.add_argument("server", help="Server name or ID")
    p.add_argument("channel", nargs="?", help="Channel or forum, name or ID (about a second)")
    p.add_argument("--all", action="store_true",
                   help="Search every channel instead; Discord allows about one search every 4 s, so a big "
                        "server takes minutes (for bulk listing)")
    args = p.parse_args(argv)
    if bool(args.channel) == args.all:
        p.error("name a channel or forum (fast), or use --all to search every channel (minutes on a big server)")

    g = resolve_guild(args.server)
    if args.all:
        only = [c["id"] for c in api.get_guild_channels(g["id"]) if c.get("type", 0) in (0, 5, 15, 16)]
        minutes = len(only) * 4.5 / 60
        wait = f"about {minutes:.0f} min" if minutes >= 1.5 else "under a minute or two"
        print(f"  Searching {len(only)} channels one at a time ({wait}).", file=sys.stderr)
    else:
        only = [resolve_channel(args.channel, g["id"])["id"]]
    data = api.get_active_threads(g["id"], only)
    thread_list = data.get("threads", [])
    failed = data.get("failed") or []
    if failed:
        names = ", ".join(f"#{ch.get('name', ch.get('id'))}" for ch, _error in failed[:5])
        more = f" and {len(failed) - 5} more" if len(failed) > 5 else ""
        print(f"  Warning: could not list threads in {len(failed)} channel(s) ({names}{more}); "
              f"first error: {failed[0][1]}", file=sys.stderr)
    if not thread_list:
        print("  No active threads." + (" (list incomplete)" if failed else ""))
        return
    lines = []
    for t in thread_list:
        name = t.get("name", "?")
        tid = t["id"]
        count = t.get("message_count", "?")
        lines.append(f"  {tid:20}  🧵 {name}  ({count} messages)")
    print("\n".join(lines))


def members(argv):
    p = argparse.ArgumentParser(allow_abbrev=False, prog="discord members", description="List or search server members.")
    p.add_argument("server", help="Server name or ID")
    p.add_argument("-q", "--query", help="Search for members by name")
    p.add_argument("-n", "--limit", type=int, default=50, help="Max results")
    args = p.parse_args(argv)

    g = resolve_guild(args.server)
    if args.query:
        data = api.search_guild_members(g["id"], args.query, limit=args.limit)
    else:
        data = api.get_guild_members(g["id"], limit=args.limit)
    print(fmt.format_members(data))


def me(argv):
    p = argparse.ArgumentParser(allow_abbrev=False, prog="discord me", description="Show current user info.")
    p.parse_args(argv)

    data = api.get_me()
    name = data.get("global_name") or data["username"]
    lines = [
        f"  {name} (@{data['username']})",
        f"  ID: {data['id']}",
    ]
    if data.get("email"):
        lines.append(f"  Email: {data['email']}")
    if data.get("phone"):
        lines.append(f"  Phone: {data['phone']}")
    print("\n".join(lines))


_ALIASES = {
    "servers": "guilds",
    "server": "guild",
    "chs": "channels",
    "msgs": "messages",
    "s": "search",
}

_COMMANDS = {
    "guilds": guilds,
    "guild": guild,
    "channels": channels,
    "messages": messages,
    "dms": dms,
    "dm": dm,
    "search": search,
    "pins": pins,
    "threads": threads,
    "members": members,
    "me": me,
}


def dispatch(cmd, argv):
    """Dispatch reading subcommands, resolving aliases."""
    canonical = _ALIASES.get(cmd, cmd)
    fn = _COMMANDS.get(canonical)
    if fn is None:
        raise RuntimeError(f"Unknown reading command: {cmd}")
    fn(argv)
