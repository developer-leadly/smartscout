# Simple container for one-time ETL
FROM node:20-alpine

WORKDIR /app

COPY package.json package-lock.json* /app/
RUN npm ci --omit=dev || npm install --omit=dev

COPY src /app/src

ENV NODE_ENV=production

CMD ["node", "src/api/run.js"]
