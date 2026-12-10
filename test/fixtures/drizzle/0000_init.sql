CREATE TABLE "posts" ("id" serial PRIMARY KEY NOT NULL, "title" text NOT NULL, "published_at" timestamp with time zone);
--> statement-breakpoint
CREATE INDEX "posts_title_idx" ON "posts" ("title");
