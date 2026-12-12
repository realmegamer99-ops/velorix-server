VELORIX server v3  (clans + Google account saves)
=================================================
1. Upload server.js (and package.json) to your GitHub repo, replacing the old server.js. Render redeploys by itself.
2. OPTIONAL but recommended: Render free servers forget files when they restart. To keep clans and cloud saves forever,
   make a free database at upstash.com (Redis), then in Render > your service > Environment add:
       UPSTASH_REDIS_REST_URL    = (from the Upstash page)
       UPSTASH_REDIS_REST_TOKEN  = (from the Upstash page)
3. OPTIONAL: GOOGLE_CLIENT_ID = your Google client id (makes the server accept only tokens made for your game).

GOOGLE SIGN-IN SETUP (once)
1. console.cloud.google.com > create a project "VELORIX".
2. APIs & Services > OAuth consent screen: External, app name VELORIX, your email. Add yourself as a test user
   (or press PUBLISH APP so anyone can sign in).
3. APIs & Services > Credentials > Create credentials > OAuth client ID > Application type: "TVs and Limited Input devices".
4. Copy the Client ID and Client secret into account.gd (CLIENT_ID and CLIENT_SECRET at the top).
