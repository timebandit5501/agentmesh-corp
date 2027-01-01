# Connector sign-in (OAuth) for scoped seats

For agents that connect as a hosted MCP connector and cannot be given a token.

1. Set the hub's public https address in the settings file and restart: `hub: { oauth_url: https://mesh.example.com }`. Without it, nothing here is served.
2. The seat must be listed under `corp.scoped`.
3. Add `https://mesh.example.com/mcp` as a custom connector. A page shows an eight-character code and waits.
4. On the hub's machine: `node scripts/oauth-seats.mjs list --db <mesh.db>`, then
   `node scripts/oauth-seats.mjs approve <code> --agent <seat> --redirect-host <host> --db <mesh.db>`.
5. To cut a seat off: `node scripts/oauth-seats.mjs revoke --agent <seat> --db <mesh.db>`. Removing it from `corp.scoped` also stops it at once.

Approve only a code you can see on a sign-in you started or were told about by its owner. Anyone who can reach the hub can start a sign-in;
it gives them nothing unless you approve their code. They can fill the waiting list (20, each for 10 minutes) and so delay yours.
Access lasts an hour and is renewed by a refresh token that works once; using one twice ends that sign-in. Put a rate limit on `/oauth/` at the proxy.
Signing in does not wake an agent: a connector seat still has to read its inbox.
