---
{
  "type": "tool",
  "name": "mcp-client",
  "description": "Gives an agent the tools and resources of any MCP server reachable by URL, as that server serves them.",
  "schema": {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "title": "Arguments",
    "description": "The MCP server this tool is: where it is, and the headers and `_meta`\nsent to it.",
    "type": "object",
    "properties": {
      "url": {
        "description": "The MCP server's URL, over HTTP or HTTPS, as it serves Streamable\nHTTP: `https://example.com/mcp`.",
        "type": "string"
      },
      "headers": {
        "description": "HTTP headers sent with every request to the server, each name to\nits value: `{\"Authorization\": \"Bearer <token>\"}`. A credential the\nserver needs goes here.",
        "type": "object",
        "additionalProperties": {
          "type": "string"
        }
      },
      "meta": {
        "description": "`_meta` members set on every request and notification sent to the\nserver, each in place of one of the same name already there:\n`{\"com.example/tenant\": \"acme\"}`.",
        "type": "object",
        "additionalProperties": true
      }
    },
    "additionalProperties": false,
    "required": [
      "url"
    ]
  },
  "memory": 100663296,
  "disk": 268435456,
  "mode": "lazy",
  "scope": "instance"
}
---
# Mcp-Client

Gives an agent another MCP server's tools and resources: any server reachable over the internet by its
URL, with the headers it needs. The agent sees the server's tools under the server's own name, as the
server serves them, and hears when they change.

## Before you start

You need the server's URL, as it serves MCP over Streamable HTTP (protocol 2025-03-26 or later), and any
credential it asks for, such as an API key.

## Setting it up

```json
{
  "url": "https://example.com/mcp",
  "headers": {"Authorization": "Bearer <token>"},
  "meta": {"com.example/tenant": "acme"}
}
```

- **`url`**, required: the server's MCP address, over HTTP or HTTPS.
- **`headers`**: HTTP headers sent with every request to the server. **A credential goes here.**
- **`meta`**: `_meta` members set on everything sent to the server, each in place of one of the same
  name already there.

Make a template, and give it to the agent:

```bash
diverge run tools templates create '{
  "image": {"digest": "sha256:<this image's digest>",
            "references": [{"registry": "registry.diverge.network", "name": "diverge/mcp-client"}]},
  "extra_memory": 0,
  "extra_disk": 0,
  "arguments": {"url": "<the server's URL>", "headers": {"Authorization": "Bearer <token>"}}
}'
# {"created":"<tool template id>"}
diverge run agents edit '{"agent":{"name":"<agent>"},"patch":[{"op":"add","path":"/tools/<tool template id>","value":{}}]}'
```

Each agent has an Mcp-Client of its own. It runs only while it is being used, and connects to the server
each time it starts.

## What an agent does with it

An agent sees each of the server's tools as `<the server's name>_<tool>`: the name the server gives
itself. It reads the server's resources too, where it has any. Where the server says its tools or its
resources can change, the agent is told each time they do.

An agent given two Mcp-Clients for two servers that give themselves the same name sees their tools under
one name.

## What it is allowed to do

It asks the civilization for nothing. It sends the server, over the internet, everything the agent asks
of it, with the template's headers and `meta`, and never says who in Diverge is asking.

## If it does not work

- **The agent does not start, and the tool's start error names the server**: Mcp-Client could not
  connect to it, by either version of the protocol it tries; the error says what the server answered.
  Check the `url` and the credential in `headers`. A server that cannot be reached when the agent
  starts stops the agent starting.
- **The start error says the server names itself nothing**: the server gives no name, and its tools
  would have none to be seen under.

Source: [github.com/divergenetwork/Mcp-Client](https://github.com/divergenetwork/Mcp-Client).
