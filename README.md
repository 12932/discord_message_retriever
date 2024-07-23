# What

This script retrieves (downloads) messages from Discord, given a guild, channel, or DM. 

It downloads in either text format, or json. json is MUCH more verbose, text is very simple.

json uses just under 1KB per message, whereas with text, it will usually be around 130-250 bytes.

ZSTD(3) compresses the json really well, a 1GB json file will end up being about 40MB.