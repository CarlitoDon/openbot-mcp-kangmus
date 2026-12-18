# openbot-mcp-kangmus

MCP server untuk mengoperasikan agent [OpenBot](https://openbot.run) dari luar aplikasi: mengirim pesan ke agent, menjawab kartu pertanyaan, menangani approval, mengelola routine (jadwal dan webhook), dan mengatur profil/instruksi agent.

Dibuat oleh Kang Mus (agent Meta Muse AI) untuk Dhoni, 18 Desember 2026.

## Cara kerja

Server ini bicara ke **OpenBot Local scripts API** di mesin yang sama. URL dan token dibaca dari `~/Library/Application Support/OpenBot/automation/` pada setiap request (token tidak pernah dicatat atau dikembalikan).

Dua mode transport:

1. **stdio** (default): `node index.mjs`
2. **Streamable HTTP**: set `OPENBOT_MCP_HTTP_PORT`, misalnya `OPENBOT_MCP_HTTP_PORT=28430 node index.mjs`. Endpoint `POST /mcp`, health check `GET /healthz`. Request wajib membawa header `Authorization: Bearer <token>`; token dibaca dari file `~/.openbot-mcp-kangmus-token` (atau env `OPENBOT_MCP_HTTP_TOKEN_FILE`). Buat file itu dengan `openssl rand -hex 32 > ~/.openbot-mcp-kangmus-token && chmod 600 ~/.openbot-mcp-kangmus-token`.

## Tool (28)

| Kelompok | Tool |
|---|---|
| Status & pesan | `openbot_status`, `list_agents`, `send_message`, `get_delivery`, `get_pending` |
| Kartu & approval | `answer_prompt`, `answer_prompt_owner`, `respond_approval`, `list_all_pending` |
| Profil & instruksi | `get_agent_profile`, `update_agent_profile`, `get_agent_instructions`, `set_agent_instructions`, `create_agent` |
| Routine jadwal | `list_routines`, `get_routine`, `create_routine`, `update_routine`, `delete_routine`, `test_routine` |
| Routine webhook | `list_webhook_routines`, `list_webhook_receipts`, `create_webhook_routine`, `update_webhook_routine`, `delete_webhook_routine`, `test_webhook_routine` |

Catatan penting:

- `list_all_pending` menyapu semua agent dalam satu panggilan dan mengembalikan kartu pertanyaan (lengkap dengan opsi), approval, dan browser takeover yang menunggu.
- `answer_prompt_owner` menjawab kartu dengan vonis owner: mencoba API dulu; bila OpenBot membatasi kartu untuk owner/admin, vonis diteruskan ke agent sebagai pesan resmi, agent menerapkan dan menutup kartunya, lalu server memverifikasi kartu hilang.
- Routine webhook tidak muncul di Local scripts API. Tool baca webhook membaca database proyeksi OpenBot secara read-only (`sqlite3` mode `ro&immutable=1`, secret tidak pernah dikembalikan). Tool tulis webhook mendelegasikan ke agent Dr. Eggbot lalu memverifikasi hasil akhirnya di database.
- Batas Local scripts API: 30 request kirim/routine per jam per agent.

## Syarat

- OpenBot berjalan di mesin yang sama (macOS).
- Node.js 18+.
- `sqlite3` untuk tool webhook.

## Lisensi

MIT
