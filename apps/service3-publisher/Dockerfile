# Build with context = repo root:
# docker build -f apps/service3-publisher/Dockerfile . -t service3-publisher:latest
FROM node:22-alpine AS deps
WORKDIR /work
COPY package.json tsconfig.json ./
COPY packages ./packages
COPY apps/service3-publisher/package.json apps/service3-publisher/tsconfig.json ./apps/service3-publisher/
# Copy all source files for all packages
COPY packages/config/src ./packages/config/src
COPY packages/logger/src ./packages/logger/src
COPY packages/kafka/src ./packages/kafka/src
COPY apps/service3-publisher/src ./apps/service3-publisher/src
RUN corepack enable && npm i --workspaces
RUN npm install typescript
# Build and pack internal packages to real tarballs
RUN npm run -w @poc/config build -s && npm pack -w @poc/config
RUN npm run -w @poc/logger build -s && npm pack -w @poc/logger
RUN npm run -w @poc/kafka build -s && npm pack -w @poc/kafka

# Build the app and install production deps using packed tarballs (no workspace links)
RUN npm run -w apps/service3-publisher build \
 && cd apps/service3-publisher \
 && rm -rf node_modules package-lock.json \
 && npm i --omit=dev --workspaces=false ../../poc-config-0.1.0.tgz ../../poc-logger-0.1.0.tgz ../../poc-kafka-0.1.0.tgz

FROM gcr.io/distroless/nodejs22:nonroot
WORKDIR /app
ENV NODE_ENV=production
COPY --from=deps /work/apps/service3-publisher/dist ./dist
COPY --from=deps /work/apps/service3-publisher/node_modules ./node_modules
USER 10001
CMD ["dist/index.js"]
