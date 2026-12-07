# MoneyLabs

Independent MoneyLabs sales funnel, NMI checkout, one-click upgrade flow, reporting database, and campaign admin.

## Funnel

| Route | Product | Price | Discount |
|---|---|---:|---:|
| `/` | MoneyLabs | $47 | — |
| `/oto1` | Done-For-You | $197 | $97 |
| `/oto2` | Automated Profits | $97 | $47 |
| `/oto3` | Instant Income | $67 | $37 |
| `/oto4` | Cyber Protection | $127 | $97 |
| `/oto5` | Autopilot Earnings | $147 | $47 |
| `/oto6` | High-Ticket Payout | $97 | $47 |
| `/oto7` | Reseller & License Rights | $167 | $67 |
| `/thankyou` | Order completion and onboarding | — | — |

The original page videos remain hosted by the source video provider. Checkout and upgrade links are handled by this application.

## Infrastructure

- Payments: NMI Collect.js hosted fields for the initial checkout, NMI Customer Vault for one-click upgrades, and NMI transaction/refund reconciliation.
- Database: a dedicated Neon Postgres database configured through this project's `DATABASE_URL`; it must not point to another offer's database.
- Hosting: Node-compatible deployment through `server.mjs` (or the included Vercel adapter if intentionally used).
- Admin: `/admin`, PIN `127`; protected lead data PIN `0720`.

Create a separate deployment and a dedicated Neon database for this offer, then populate the variables listed in `.env.example`. Never point this clone at QLabs' production database and never commit production credentials.

The active payment path requires `NMI_ENV`, `NMI_PUBLIC_KEY`, and `NMI_PRIVATE_KEY`. The public key is exposed only to NMI's hosted tokenization script; the private key remains server-side.

## Local verification

```bash
npm install
npm test
npm start
```

Run `npm run mirror` only when intentionally refreshing the source page layouts.
