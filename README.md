# SSH MCP

Very simple, for personal use only, for reference only

## Installation

```bash
cargo install --git git@github.com:Weicao-CatilGrass/ssh-mcp.git
```

## Usage

```bash
ssh-mcp user@example.com
```

The MCP server listens on `127.0.0.1:8765` only. Use `--port` to change the MCP port and `--ssh-port` to change the SSH port.

- Streamable HTTP: `http://127.0.0.1:8765/mcp`
- Legacy SSE: `http://127.0.0.1:8765/sse`

## Configuration

Zed:

```json
{
  "context_servers": {
    "ssh-mcp": {
      "url": "http://127.0.0.1:8765/mcp"
    }
  }
}
```

Other clients can register the same Streamable HTTP URL.

## Tools

- `bash`: run a command on the remote host.
- `scp`: upload or download a single file.

## License

On MIT License: [LICENSE](./LICENSE)
