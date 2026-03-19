FROM node:22-slim

WORKDIR /app
COPY package.json ./
RUN npm install
COPY tsconfig.json server.ts client.ts ./
