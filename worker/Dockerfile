# Only for scripts/compare.sh; the real Worker is deployed with wrangler.
FROM node:24-slim
WORKDIR /worker
COPY package.json package-lock.json ./
RUN npm ci
COPY bench.capnp ./
COPY src ./src
USER node
CMD ["node_modules/.bin/workerd", "serve", "bench.capnp"]
