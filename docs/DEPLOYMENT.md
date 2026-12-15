# Persistent deployment

The app is a continuously running FastAPI collector. Deploy it to an always-on Linux VM with Docker (for example, an eligible Oracle Cloud Always Free VM). Do not use a sleeping web-service tier for continuous collection.

## What this deployment provides

- Container restarts automatically after a VM reboot.
- SQLite database is stored in a named Docker volume at `/app/persist`, separate from the dossier files at `/app/data`.
- Health check is available at `/api/health`.
- Dashboard is served at `/`.

## VM prerequisites

Create an Ubuntu 22.04/24.04 VM with a public IPv4 address, install Docker Engine and the Docker Compose plugin, and allow inbound TCP 8000 in the cloud firewall/security list and the VM firewall. Keep SSH restricted to your own IP. Do not publish database files or secrets.

## Deploy

From the VM:

```bash
sudo apt-get update
sudo apt-get install -y git
git clone https://github.com/teambnbworks/bitcoin-bot.git
cd bitcoin-bot
sudo docker compose up -d --build
sudo docker compose ps
sudo docker compose logs -f --tail=100
```

Open `http://YOUR_VM_PUBLIC_IP:8000`. Verify `/api/health` reports feeds and timestamps. The dashboard is not considered live until the market stream's last-event timestamp advances.

## Historical import

After the service is running, run the resumable daily/hourly history importer once:

```bash
sudo docker compose exec btc-research python -m backend.app.backfill_history --intervals 1d,1h
```

It can take time and resumes from its SQLite checkpoint if interrupted. Avoid running multiple copies at once.

## Important operations notes

- A cloud account, VM allocation, public IP, and firewall configuration are required. These cannot be created from this repository alone.
- Free-tier capacity and availability vary by region/account and are not guaranteed.
- The named volume survives container replacement, but it does not protect against VM deletion. Configure backups before relying on long-term data.
- For production, put HTTPS in front of port 8000 using a reverse proxy and domain; do not expose the app's database file.
- This service is a research/data dashboard only. It does not connect to exchange accounts or place orders.
