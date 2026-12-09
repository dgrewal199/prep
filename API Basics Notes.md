# How APIs Work: Plain-Language Notes

## The big idea

An **API** is how one program asks another program for something.

Think of a **restaurant**:
- **You** are the client (an app, a browser, a script).
- **The kitchen** is the server (the data and the logic).
- **The waiter** is the API. You never walk into the kitchen. You give the waiter an order in a set format, and the waiter brings back food or tells you "sorry, we're out."

```
Client (your app)  ──request──►  API (waiter)  ──►  Server/DB (kitchen)
Client (your app)  ◄──response── API (waiter)  ◄──  Server/DB (kitchen)
```

Every interaction has two parts:
1. **Request**: what you're asking for
2. **Response**: what comes back, plus a status code saying whether it worked

---

## 1. HTTP methods (GET, POST, etc.)

The method is the **verb**. It says what kind of action you want.

| Method | Meaning | Restaurant version | Example |
|---|---|---|---|
| **GET** | Read something | "Can I see the menu?" | `GET /accounts/123` → get account 123 |
| **POST** | Create something new | "I'd like to place an order" | `POST /orders` → create a new order |
| **PUT** | Replace something completely | "Replace my whole order with this one" | `PUT /accounts/123` → overwrite account 123 |
| **PATCH** | Change part of something | "Just swap the fries for salad" | `PATCH /accounts/123` → update only the email |
| **DELETE** | Remove something | "Cancel my order" | `DELETE /orders/55` |

Key rules:
- **GET never changes anything.** It only reads, so calling it 100 times is safe.
- **POST creates.** Calling it twice may create two orders.

---

## 2. How endpoints work

An **endpoint** is an **address** on the server that handles one kind of request.

```
https://api.rideapp.com  /v1/quotes
└──── base URL ────────┘ └─ path ─┘
```

- **Base URL**: which server (which restaurant)
- **Path**: which thing on that server (which counter in the restaurant)
- **Method + path together** make the endpoint. These are two **different** endpoints:
  - `GET /v1/orders` → list orders
  - `POST /v1/orders` → create an order

`/v1/` is the **version**. If the API changes in a breaking way, a `/v2/` is added and old apps keep working on `/v1/`.

On the server side, the code looks roughly like this:

```python
@app.get("/v1/quotes")
def get_quote(pickup: str, dropoff: str):
    price = calculate_price(pickup, dropoff)
    return {"price": price, "currency": "CAD"}
```

The server sees "GET on /v1/quotes", sends it to this function, and the function returns data.

---

## 3. Worked example: getting a ride quote

```
GET /v1/quotes?pickup=Union+Station&dropoff=Pearson+Airport
```

In plain English: *"How much would a ride cost from Union Station to Pearson?"*

| Part | Meaning |
|---|---|
| `GET` | "I only want to read info, not book anything" |
| `/v1/quotes` | "I'm asking the quotes service, version 1" |
| `?` | "Parameters start here" |
| `pickup=Union+Station` | Parameter 1: where I start (`+` means a space) |
| `&` | "Next parameter" |
| `dropoff=Pearson+Airport` | Parameter 2: where I'm going |

**What actually travels over the network:**

```
GET /v1/quotes?pickup=Union+Station&dropoff=Pearson+Airport HTTP/1.1
Host: api.rideapp.com
Authorization: Bearer abc123xyz      ← "here's proof I'm allowed"
Accept: application/json             ← "please reply in JSON"
```

**What comes back:**

```
HTTP/1.1 200 OK
Content-Type: application/json

{
  "quote_id": "q_789",
  "price": 54.20,
  "currency": "CAD",
  "eta_minutes": 6,
  "expires_in_seconds": 120
}
```

**Then, to actually book**, you use POST, because now you're *creating* something:

```
POST /v1/rides
Content-Type: application/json

{
  "quote_id": "q_789",
  "rider_id": "u_42"
}
```

→ Response: `201 Created` with a ride ID.

### Common status codes

- `200 OK`: worked
- `201 Created`: a new thing was made (usually after a POST)
- `400 Bad Request`: you sent something wrong (e.g., missing `dropoff`)
- `401 Unauthorized`: missing or bad token
- `404 Not Found`: that endpoint or record doesn't exist
- `429 Too Many Requests`: slow down, you're hitting the rate limit
- `500 Internal Server Error`: the server broke, not you

**Rule of thumb: 4xx = your fault, 5xx = their fault.**

---

## 4. Parameters: four places to pass info

**a) Path parameters**: part of the address. They identify **which specific thing**.
```
GET /v1/accounts/123
                 └─┘ path param: account ID = 123
```
Like an apartment number: it points to exactly one record.

**b) Query parameters**: after the `?`. They **filter, search, sort, or page** results.
```
GET /v1/accounts?status=active&country=CA&limit=50&page=2
```
Like telling the waiter "only vegetarian dishes, cheapest first." Same endpoint, different options.

**c) Request body**: the payload, used with POST/PUT/PATCH. It carries **data you're sending in**, usually JSON.
```
POST /v1/accounts
{ "client_name": "Jane Doe", "product": "TFSA" }
```
The actual order form you hand over. Use it for larger or structured data, and for anything sensitive that shouldn't sit in a URL.

**d) Headers**: **metadata about the request** rather than the data itself.
```
Authorization: Bearer abc123     ← who you are
Content-Type: application/json   ← what format the body is in
```
The envelope, not the letter.

**Which one to use:**
- *Which one thing?* → path param (`/accounts/123`)
- *Which subset, and how?* → query param (`?status=active`)
- *Here's new data* → body
- *Who am I, and what format?* → header

---

## 5. Breaking down `GET /rides/555/location`

```
GET   /rides   /555   /location
 │      │       │        │
 │      │       │        └── the specific detail you want about that ride
 │      │       └── which ride (ride ID 555), a path parameter
 │      └── the collection: "rides"
 └── the action: just read, don't change anything
```

- **`GET`**: read only. Nothing is created, changed or deleted.
- **`/rides`**: the **collection** of all rides. Like opening the "Rides" folder.
- **`/555`**: a **path parameter**, the ID of one specific ride.
- **`/location`**: a **sub-resource**, one particular piece of info about ride 555.

In plain English: *"Please tell me (GET) the current location of ride #555."*

**Possible response:**
```json
{
  "ride_id": 555,
  "lat": 43.6487,
  "lng": -79.3806,
  "updated_at": "2026-12-08T21:27:05Z"
}
```

**How the path narrows down:**

| Request | Means |
|---|---|
| `GET /rides` | List all rides |
| `GET /rides/555` | Everything about ride 555 |
| `GET /rides/555/location` | Only the location of ride 555 |
| `GET /rides/555/driver` | Only the driver of ride 555 |

Each `/` goes one level deeper, from **all rides** to **one ride** to **one detail of that ride**.

Banking equivalent: `GET /clients/123/accounts` means "list the accounts belonging to client 123."

---

## 6. Why is the ride ID a path parameter and not a query parameter?

`GET /location?ride_id=555` would technically work. The path version is a **convention** that follows one rule:

> **Path = *which thing* you're talking about. Query = *how* you want to see it (filter, sort, options).**

Ride 555 is **the thing itself**, so it goes in the path.

**1. It's the identity, not a filter.**
`/rides/555` reads like an address: *the* ride 555.
`?ride_id=555` reads like a search: "out of some list, find the ones where ride_id is 555."

**2. It's required, not optional.**
Without the ID, `/rides/555/location` makes no sense. Query params are usually **optional extras**:
```
GET /rides                    ← valid, all rides
GET /rides?status=active      ← valid, only active ones
```

**3. It nests naturally.**
```
/rides/555/location
/rides/555/driver
/clients/123/accounts/9/holdings
```
With query params, the same thing gets messy:
```
/location?ride_id=555
/holdings?client_id=123&account_id=9
```

**4. "Not found" has a clear meaning.**
- `GET /rides/999` where ride 999 doesn't exist gives **404 Not Found**, because that thing isn't there.
- `GET /rides?id=999` gives **200 OK with an empty list `[]`**, because the search found nothing.

**When query params *are* right**: when filtering or searching a list.
```
GET /rides?status=active                      ← all active rides
GET /rides?driver_id=77&date=2026-12-08       ← rides for a driver on a date
GET /rides/555/location?format=geojson        ← ride 555's location, in a specific format
```
The last one uses both: `555` says *which* ride, and `format` says *how* to return it.

**Shortcut:**
- Could you write it on an envelope as an address? → **path**
- Is it like a search-box filter or a setting? → **query**

---

## 7. WebSockets vs. a regular (REST) API

**Regular API = ordering from a waiter.** You ask, you get an answer, and the conversation is **over**. For new info you have to ask again.

**WebSocket = an open phone call.** You connect once, the line **stays open**, and **either side can talk at any time**. The server can push updates without being asked.

**Ride app example.** With a regular API, the app keeps asking:
```
App: GET /rides/555/location  →  "at King & Bay"
(2 sec later)
App: GET /rides/555/location  →  "at King & Bay"     ← wasted call
(2 sec later)
App: GET /rides/555/location  →  "at Queen & Bay"
```
This is **polling**. It's wasteful and always a bit delayed.

With a WebSocket, you connect once and the server pushes updates:
```
App:    connect wss://api.rideapp.com/rides/555/live
Server: {"lat": 43.648, "lng": -79.380}
Server: {"lat": 43.650, "lng": -79.381}
Server: {"status": "driver_arrived"}
```

| | REST API | WebSocket |
|---|---|---|
| Connection | New one per request | One, stays open |
| Who starts talking | Only the client | Both sides |
| Best for | Get a quote, book a ride, fetch an account | Live driver location, chat, live stock prices, notifications |
| Simplicity | Simple, easy to cache and debug | More complex (reconnects, keeping state) |
| URL looks like | `https://...` | `wss://...` |

**Rule of thumb:** if the data changes **when you ask**, use a regular API. If it changes **on its own and you need to know right away**, use a WebSocket.

Real apps use both. A ride app uses REST to get a quote and book, then a WebSocket to show the car moving on the map.

---

## One-line summary

An endpoint is an address and the method is the verb. Path params pick *which* thing, query params *filter* it, the body carries *new data*, and headers carry *who you are*. REST is ask-and-answer, while a WebSocket is an open line where the server can speak first.
