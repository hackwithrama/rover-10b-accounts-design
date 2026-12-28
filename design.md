# Signup System Design — 10 Billion Accounts

## Goals

- Support **10 billion** accounts.
- Username and email must both be **unique**.
- Availability check while the user is typing must return in **milliseconds**.
- Memory and operational cost must stay reasonable.
- Handle concurrent signups, double-submits, retries, and future growth safely.

---

## High-Level Architecture

```
[Client]
   │
   ▼
[Availability Service]  ← Bloom / Cuckoo filter (in-memory)
   │
   ▼
[Uniqueness Service]    ← Sharded tables (source of truth)
   │
   ▼
[User Service]          ← Full user profile (optional separate store)
```

- **Availability Service**: Extremely fast “is this free?” checks while typing.
- **Uniqueness Service**: Authoritative ownership of usernames and emails.
- **User Service**: Stores the actual account once both uniqueness claims succeed.

---

## Normalization

Always normalize before any check or insert.

```rust
use unicode_normalization::UnicodeNormalization;

fn normalize(value: &str) -> String {
    value
        .trim()
        .to_lowercase()
        .nfc()
        .collect()
}

// Usage
let original_username = "Alice";
let normalized_username = normalize(original_username); // "alice"

let original_email = "Alice@Example.com";
let normalized_email = normalize(original_email);       // "alice@example.com"
```

Store the **original** casing for display, but enforce uniqueness on the **normalized** form.

---

## Uniqueness Storage

### Separate sharded tables

| Table              | Shard key          | Purpose                  |
|--------------------|--------------------|--------------------------|
| `username_claims`  | `hash(username)`   | Unique username ownership|
| `email_claims`     | `hash(email)`      | Unique email ownership   |

### Schema example (PostgreSQL)

```sql
CREATE TABLE username_claims (
    username        TEXT PRIMARY KEY,          -- normalized (PRIMARY KEY already creates a unique B-tree index)
    request_id      UUID NOT NULL,
    status          TEXT NOT NULL,             -- 'pending' | 'confirmed'
    created_at      TIMESTAMPTZ DEFAULT now(),
    updated_at      TIMESTAMPTZ DEFAULT now()
);
```

(Same pattern for `email_claims`.)

### Claiming a username + email (with compensation)

```rust
use uuid::Uuid;
use thiserror::Error;

#[derive(Error, Debug)]
enum SignupError {
    #[error("username already taken")]
    UsernameTaken,
    #[error("email already taken")]
    EmailTaken,
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
}

async fn claim_username(
    pool: &sqlx::PgPool,
    username: &str,
    request_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "INSERT INTO username_claims (username, request_id, status) 
         VALUES ($1, $2, 'pending')
         ON CONFLICT (username) DO NOTHING"
    )
    .bind(username)
    .bind(request_id)
    .execute(pool)
    .await?;

    Ok(result.rows_affected() > 0)
}

async fn release_username(
    pool: &sqlx::PgPool,
    username: &str,
    request_id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "DELETE FROM username_claims
         WHERE username = $1 AND request_id = $2 AND status = 'pending'"
    )
    .bind(username)
    .bind(request_id)
    .execute(pool)
    .await?;
    Ok(())
}

async fn signup(
    username: &str,
    email: &str,
    request_id: Uuid,
) -> Result<(), SignupError> {
    let u_norm = normalize(username);
    let e_norm = normalize(email);

    let u_pool = get_shard_pool(&u_norm).await;
    let e_pool = get_shard_pool(&e_norm).await;

    // 1. Claim username
    if !claim_username(&u_pool, &u_norm, request_id).await? {
        return Err(SignupError::UsernameTaken);
    }

    // 2. Claim email
    if !claim_email(&e_pool, &e_norm, request_id).await? {
        let _ = release_username(&u_pool, &u_norm, request_id).await;
        return Err(SignupError::EmailTaken);
    }

    // 3. Create the actual user record
    create_user_profile(username, email, request_id).await?;

    // 4. Confirm claims
    confirm_claim(&u_pool, &u_norm, request_id).await?;
    confirm_claim(&e_pool, &e_norm, request_id).await?;

    // 5. Update filters
    username_filter.add(&u_norm);
    email_filter.add(&e_norm);

    Ok(())
}
```

**Compensation notes:**
- If the process crashes after username claim but before email claim, a background job cleans up `pending` rows older than N minutes.
- The unique index is what actually prevents two different users from both succeeding.

---

## Fast Availability Checks (while typing)

### Bloom / Cuckoo filter

```rust
use cuckoofilter::CuckooFilter; // or equivalent

struct AvailabilityService {
    username_filter: CuckooFilter,
    email_filter: CuckooFilter,
}

impl AvailabilityService {
    async fn check_username(&self, raw: &str) -> &'static str {
        let n = normalize(raw);
        if n.is_empty() {
            return "invalid";
        }

        // Fast path: filter says definitely not present
        if !self.username_filter.contains(&n) {
            return "available";
        }

        // Slow path: confirm with source of truth
        match uniqueness_client.username_exists(&n).await {
            Ok(true) => "taken",
            Ok(false) => "available", // false positive
            Err(_) => "error",
        }
    }
}
```

**Memory estimate** (for both username + email filters):

| False-positive rate | Bits / element | Total RAM |
|---------------------|----------------|-----------|
| 1%                  | ~9.6           | ~24 GB    |
| 0.1%                | ~14.4          | ~36 GB    |

**Recommendation**: Prefer a **Cuckoo filter** if deletes are frequent. Classic Bloom filter is fine if you rebuild periodically.

### Restart & deletes

- Persist the filter periodically, or rebuild from the claims tables + change log.
- Cuckoo filter supports deletion; classic Bloom does not.

---

## What Actually Prevents Two Users from Taking the Same Username?

**The unique index on the shard that owns that username.**

```rust
// Concurrent inserts of the same username hit the same shard:
// Task A: INSERT ... VALUES ('alice')  → Ok
// Task B: INSERT ... VALUES ('alice')  → UniqueViolation / 0 rows affected
```

Bloom filters and Redis only reduce load; they do not provide correctness under concurrency.

---

## Double-Click and Network Retries (Idempotency)

```rust
async fn handle_signup(
    request_id: Uuid,
    username: &str,
    email: &str,
) -> Result<SignupResult, SignupError> {
    // Check if this request was already processed
    if let Some(existing) = get_idempotency_result(request_id).await? {
        return Ok(existing);
    }

    let result = signup(username, email, request_id).await;
    
    // Store result (success or error) for retries
    store_idempotency_result(request_id, &result).await?;
    
    result
}
```

Client generates a UUID `request_id` once per signup attempt and reuses it on retries.

---

## Adding Shards Later

Do **not** use `hash % N`.

Use **consistent hashing**:

```rust
use sha2::{Sha256, Digest};
use std::collections::BTreeMap;

fn hash_key(key: &str) -> u64 {
    let mut hasher = Sha256::new();
    hasher.update(key.as_bytes());
    let result = hasher.finalize();
    u64::from_be_bytes(result[..8].try_into().unwrap())
}

struct ConsistentHash {
    ring: BTreeMap<u64, String>,
}

impl ConsistentHash {
    fn new(shards: &[String], virtual_nodes: u32) -> Self {
        let mut ring = BTreeMap::new();
        for shard in shards {
            for i in 0..virtual_nodes {
                let key = format!("{}:{}", shard, i);
                ring.insert(hash_key(&key), shard.clone());
            }
        }
        Self { ring }
    }

    fn get_shard(&self, key: &str) -> &str {
        let h = hash_key(key);
        self.ring
            .range(h..)
            .next()
            .or_else(|| self.ring.iter().next())
            .map(|(_, shard)| shard.as_str())
            .expect("ring is not empty")
    }
}
```

Adding the 11th physical shard moves only ~1/11 of the data.

Many systems pre-create 1024–4096 logical shards and map them onto physical servers. Adding a server then only rebalances logical shards.

---

## Recommended Signup Flow

1. User types → Availability Service checks filter.
2. User submits → client sends `request_id` + normalized username + email.
3. Uniqueness Service:
   - Check idempotency key.
   - Insert username claim (unique index).
   - Insert email claim (unique index).
   - On partial failure → compensate.
4. On success → create the full user record.
5. Add the new username and email to the filter(s).

---

## Summary of Key Decisions

| Concern                      | Solution                                      |
|-----------------------------|-----------------------------------------------|
| Uniqueness                  | Unique index on sharded claims tables         |
| Fast typing checks          | Bloom / Cuckoo filter                         |
| Memory at 10B               | ~24–36 GB for filters                         |
| Partial failure             | Saga-style compensation + pending cleanup     |
| Double-click / retry        | Idempotency key                               |
| Adding shards               | Consistent hashing (move fraction of data)    |
| Case sensitivity            | Normalize to lowercase before uniqueness      |

This design keeps availability checks fast, uniqueness correct under concurrency, memory usage reasonable, and growth manageable without moving the entire dataset.