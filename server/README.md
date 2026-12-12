# Playing online

Grid Skate rooms hold up to 10 skaters and are joined by link. Press Tab, open **Online**, and choose
**Create room**; send the invite link to your friends. Press Enter or T to chat.

## How it runs

- `api/ws.js` is the room server. Vercel serves it at `/api/ws` as a WebSocket function.
- `lib/rooms.js` keeps the rooms: it checks and trims names, looks, chat and tricks, caps rooms at 10,
  and passes each skater's position frames on to the others.
- `lib/redis.js` links room servers through Redis when the project has a `REDIS_URL`. Vercel can run
  several copies of the function at once, and two friends can land on different copies. Without
  Redis they won't see each other then, so add Redis before sharing rooms widely.

Connections close when the function reaches its time limit (5 minutes on the Hobby plan). The game
reconnects on its own and the other players don't see a gap.

## Adding Redis

In the Vercel dashboard, open the project, go to **Storage** (or the Marketplace), add a Redis
database and connect it to this project. It sets `REDIS_URL`. Redeploy, then open `/api/ws`:
`"shared":true,"linked":true` means rooms are shared across instances.

## Running it on your computer

```
npm install
npm run dev
```

Then open http://localhost:8787/?room=test in two browser windows.
