# NittanyAuction-Phase2

The codebase and requirements for the NittanyAuction project. 

## Prerequisites

- Python 3.9+
- PostgreSQL running locally on port 5432

## Setup

### 1. Configure environment variables

In order to copy `.env.example` to `.env` and fill in your values:

```bash
cp .env.example .env
```

The `.env` file requires:
- `DATABASE_USER` — a PostgreSQL username
- `DATABASE_PASSWORD` — a PostgreSQL password
- `MASTER_KEY` — a random secret key used for session signing

### 2. Set up the PostgreSQL database

To create the database in PostgreSQL, the following command is needed:

```bash
psql -U postgres -c "CREATE DATABASE NittanyAuction;"
```

The schema (tables for `Users`, `Helpdesk`, `Bidders`, `Sellers`) is automatically created on startup, there are no manual migrations needed.

### 3. Install dependencies

To install all the dependent libraries and all, run the following: 

```bash
pip install -r requirements.txt
```

### 4. Run the server

To run the server:

```bash
uvicorn app:app --reload
```

Here, the `--reload` flag enables hot reloading so the server restarts automatically on code changes.

The app will be available at [http://localhost:8000](http://localhost:8000).

## Data

On first startup, the app automatically populates the database from CSV files in the `NittanyAuctionDataset_v1/` directory. User passwords are hashed with SHA-256 before being stored.

## User Roles

The app supports three roles, determined by which table a user appears in:

`helpdesk` -> Support staff
`seller` -> Users who list auction items
`buyer` -> Users who bid on items