FROM public.ecr.aws/lambda/nodejs:20 AS base
WORKDIR /var/task
COPY package.json package-lock.json* .npmrc* ./
RUN npm install --omit=dev || true
COPY tsconfig.json ./
COPY src ./src
RUN npm install --save-dev typescript && npx tsc -b
RUN echo 'export { handler } from "./dist/handler.js";' > index.mjs
CMD [ "index.handler" ]
