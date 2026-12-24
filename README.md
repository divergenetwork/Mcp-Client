# Mcp-Client

A tool for [Diverge](https://github.com/divergenetwork/Diverge): it gives an
agent another MCP server's tools and resources, any server reachable by its
URL over Streamable HTTP, under the server's own name.

| argument | what it is |
|---|---|
| `url` | the server's MCP address |
| `headers` | HTTP headers sent with every request to it, a credential among them |
| `meta` | `_meta` members set on everything sent to it |

The [document](.diverge/DIVERGE.md) says how to give an agent the tool, and
the rest.

What follows is for building and releasing the image.

## Building

```sh
cargo test --locked
podman build -f Containerfile .
```

## Releasing

By hand: Actions, `release mcp-client`, Run workflow. The image's version is
the `version` of `Cargo.toml`. [RELEASE.md](RELEASE.md) has the whole of it.

## License

[MIT](LICENSE), © Objective Artificial Intelligence, Inc.
