# Connector sign-in (OAuth) for scoped seats

For agents that connect as a hosted MCP connector and cannot be given a token.

1. Set the hub's public https address in the settings file and restart: `hub: { oauth_url: https://mesh.example.com }`. Without it, nothing here is served.
2. The seat must be listed under `corp.scoped`.
3. Add `https://mesh.example.com/mcp` as a custom connector. A page shows an eight-character code and waits.
4. On the hub's machine: `node scripts/oauth-seats.mjs list --db <mesh.db>`, then
   `node scripts/oauth-seats.mjs approve <code> --agent <seat> --redirect-uri <address> --db <mesh.db>`.
   Take the address from the provider's own documentation, not from the list: it is how you know the sign-in goes to them. A client's name proves nothing.
5. To cut a seat off: `node scripts/oauth-seats.mjs revoke --agent <seat> --db <mesh.db>`. That takes effect at once. Removing the seat from `corp.scoped` in
   the settings file also ends its sign-ins, but not at the moment you save: a running hub reads the file when it starts, so restart the hub
   (running `oauth-seats.mjs` also applies the file's removal to the database).

Approve only a code you can see on a sign-in you started or were told about by its owner. Anyone who can reach the hub can start a sign-in;
it gives them nothing unless you approve their code. They can fill the waiting list (20, each for 10 minutes) and so delay yours.
Access lasts an hour and is renewed by a refresh token that works once; using one twice ends that sign-in. The hub limits `/oauth/` requests for all callers together; before it is reachable from outside, also put a per-address limit at the proxy (with a Cloudflare tunnel: one rate limiting
rule on the hub's hostname for paths starting `/oauth/`, counted by client address, for example 30 requests a minute). The hub cannot do this
itself, because behind a tunnel every caller arrives from the same address.
Signing in does not wake an agent: a connector seat still has to read its inbox.
