# Run Flowfile for a team

This guide is for whoever runs the server: how to install, secure, back up and upgrade it.

A team server has three containers, a core API, a compute worker and a frontend, and two places with data: internal storage (catalog database, tables, logs) and user data (flows, uploads, outputs).

![A team deployment: frontend (port 8080), Core API, and Worker as containers in one docker compose stack, with optional kernel containers alongside on the Docker socket; underneath, the two volumes worth backing up — internal storage (catalog DB, Delta tables, logs) and user data (flows, uploads, outputs).](../assets/images/concepts/team-deployment-architecture.svg)

## 1. Choose a setup

For one person, the [desktop app](deployment/desktop.md) or the [Python package](deployment/python.md) is enough. For a team, use [Docker](deployment/docker.md): it has sign-in, encrypted secrets per user, a shared catalog and sharing with groups. [Deployment](deployment/index.md) compares the options.

## 2. Start and secure it

```bash
git clone https://github.com/edwardvaneechoud/Flowfile.git
cd Flowfile
docker compose up -d          # frontend on :8080
```

The setup wizard asks for a master key, which encrypts every password and token your users store. Without it those secrets cannot be recovered. Generate one, put it in `.env`, and back it up:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

The compose file has development defaults for `JWT_SECRET_KEY` and `FLOWFILE_INTERNAL_TOKEN`. Replace both before anyone else can reach the server. The [production checklist](deployment/docker.md#production-checklist) lists every value.

For a server deployment, the [flowfile-hosting kit](https://github.com/Edwardvaneechoud/flowfile-hosting) runs published images behind HTTPS. Its installer generates these secrets, and it has `make update`, `backup`, `restore` and `health`.

## 3. Who sees what

Users see what they own and what is shared with a group they are in.

- A global admin creates [user groups](deployment/sharing.md); group owners manage their own membership from there.
- Resource owners grant a group **use** (run it, read it) or **manage** (edit and re-share) per resource.
- A grant on a catalog or schema covers everything in it. Use this to give a team its own area.
- A shared secret can be used in a flow but never read. Someone who changes the host of a shared connection must enter its credentials again.

To let everyone see everything, make one group with all users and grant it the catalogs.

![The sharing model: a user group holds a use grant on a connection (run and read) and a manage grant on a namespace (edit and re-share); the namespace grant cascades to the tables and flows inside it, while a secret can only ever be use-only — never readable.](../assets/images/concepts/sharing-model.svg)


## 4. Back it up

Back up two things: the `flowfile-internal-storage` volume (catalog database, Delta table data, logs) and the user-data volume (flows, uploads, outputs). The [Docker reference](deployment/docker.md) lists every volume and environment variable. New catalog tables can also be stored in S3.

## 5. Run it

- **Schedules**: the scheduler is on in the compose file, so users' [schedules](visual-editor/catalog/schedules.md) run.
- **Command line**: the [CLI](deployment/cli.md) runs flows and loads sample data.
- **Python code**: [kernels](visual-editor/kernels.md) run it in Docker containers, for which core needs the Docker socket. Without it, Python Script and Polars code nodes do not run; other nodes do.
- **Git**: [Projects](projects.md) write flows, connections without passwords, and catalog definitions to a git folder. On a server only an admin can use them, after setting `FLOWFILE_ENABLE_PROJECTS`. They hold no table data, so they do not replace a backup.

## 6. Upgrade

The compose file in the repository builds the images from source. Get the new version and build again:

```bash
git pull
docker compose up -d --build
```

The hosting kit uses published images instead: run `make update` there. Flows and data are in the volumes and stay. Kernel images have their own version; see the [Docker reference](deployment/docker.md#docker-images).

---

**Start here:** clone the repository, run `docker compose up -d`, and open `http://localhost:8080`.
