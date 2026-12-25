// Checks the memory ordering for reading the index without a lock, which testing on x86 can not as the CPU hides most
// mistakes, and ThreadSanitizer can not as all of the accesses are atomic.
//
// This is a model with the same steps and ordering as Gen::find_unlocked(), Gen::pin(), Gen::drop_incomplete(), Gen::drop_moving(),
// SectorWriter, Gen::insert_lookaside(), Gen::delete_lookaside(), Gen::complete(), Gen::wait_for_readers(),
// Gen::set_committed(), Gen::write_buffer() and Gen::finish_read(), so change it with those.  It tries every value which the C++ memory model
// allows each load to return, however old, and then weakens the ordering of each step in turn, which must fail.
//
// Only one thread at a time writes, and it does not depend on the readers other than for pins, see pin().  So all of its stores can be recorded first,
// each with its "view": the oldest store to each location which can still be loaded by a thread which has synchronized
// with it.  A load may return any store not older than the view of its thread.

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <string>
#include <vector>

enum Location { STATE, ENTRY0, ENTRY1, COMMITTED, NODE1, NODE2, NEXT1, NEXT2, MAGIC, RECORD, SUBMITTED, DISK, LOCATIONS };
enum Order { RELAXED, SYNC };  // the latter is release or acquire
using View = std::array<int, LOCATIONS>;

static View join(View a, const View &b) {
  for (int i = 0; i < LOCATIONS; i++) a[i] = std::max(a[i], b[i]);
  return a;
}

// The ordering of each step.
struct Orders {
  Order entry_store = SYNC, entry_load = SYNC, state_end = SYNC, state_load = SYNC, committed_store = SYNC,
        committed_load = SYNC, write_fence = SYNC, read_fence = SYNC, node_store = SYNC, node_load = SYNC,
        magic_store = SYNC, magic_load = SYNC, submitted_store = SYNC, submitted_load = SYNC, pin_fence = SYNC, reuse_fence = SYNC, unpin = SYNC;
  bool check_state = true, committed_before_check = true, pin_before_check = true;
};
static Orders orders;

struct Store {
  int value;
  View view;
  int section;  // times that the mutex had been locked
};

static std::vector<Store> stores[LOCATIONS];

struct Writer {
  View view{}, fence{};
  int section = 0;
  std::vector<View> unlocked{View{}};  // view on unlocking for each section, 0 is before any

  void init(Location l, int value) { stores[l] = {{value, View{}, 0}}; }
  void store(Location l, int value, Order order) {
    view[l] = stores[l].size();
    View v = order == SYNC ? view : fence;
    v[l] = view[l];
    stores[l].push_back({value, v, section});
  }
  int load(Location l) { return stores[l].back().value; }  // only this thread writes
  void release_fence() { fence = view; }
  void lock() { section++; }  // it need not synchronize with readers, as these do not write
  void unlock() { unlocked.push_back(view); }
};

// The choices made in this run, and how to try the next.
struct Choices {
  std::vector<std::pair<int, int>> taken;  // choice, of how many
  size_t next = 0;
  int choose(int n) {
    if (next == taken.size()) taken.push_back({0, n});
    return taken[next++].first;
  }
  bool advance() {
    next = 0;
    while (!taken.empty() && ++taken.back().first == taken.back().second) taken.pop_back();
    return !taken.empty();
  }
};
static Choices choices;

struct Reader {
  View view{}, fence{};
  int section = 0;      // it has seen a store from this one, so can not lock the mutex before it
  int last = 1 << 30;  // while it has the mutex, that of the last which can be seen

  int load(Location l, Order order) {
    auto &all = stores[l];
    int end = all.size();
    while (all[end - 1].section > last) end--;
    int i = view[l] + choices.choose(end - view[l]);
    view[l] = i;
    section = std::max(section, all[i].section);
    fence = join(fence, all[i].view);
    if (order == SYNC) view = join(view, all[i].view);
    return all[i].value;
  }
  void acquire_fence() { view = join(view, fence); }
  void lock(const Writer &w) {
    last = section + choices.choose(w.section - section + 1);
    view = join(view, w.unlocked[last]);
  }
};

const int HEAD = 0xff, CHANGE = 0x100;  // the first node in the lookaside, 1 or 2, and the version
const int EMPTY = 0, KEY = 1, OTHER = 2, MOVED = 3;  // the last is an entry for the key, of the copy

// With a list of nodes in the lookaside.
static void init(Writer &w, int head, int e0, int e1, int node1 = OTHER, int next1 = 0, int node2 = OTHER) {
  w.init(STATE, head);
  w.init(ENTRY0, e0);
  w.init(ENTRY1, e1);
  w.init(COMMITTED, 0);
  w.init(NODE1, node1);
  w.init(NEXT1, next1);
  w.init(NODE2, node2);
  w.init(NEXT2, 0);
}

static void set_head(Writer &w, int head) { w.store(STATE, (w.load(STATE) & ~HEAD) + head, RELAXED); }

// SectorWriter
static void change(Writer &w, const std::function<void()> &f) {
  w.lock();
  w.store(STATE, w.load(STATE) + CHANGE, RELAXED);
  f();
  w.store(STATE, w.load(STATE) + CHANGE, orders.state_end);
  w.unlock();
}

struct Found {
  int n, committed, moved;
};

static void find_nodes(Reader &r, int head, Order order, Found *found) {
  for (int n = head, i = 0; n && i < 3; i++) {
    found->n += r.load(n == 1 ? NODE1 : NODE2, order) == KEY;
    n = r.load(n == 1 ? NEXT1 : NEXT2, order);
  }
}

static bool find_unlocked(Reader &r, Found *found) {
  for (int tries = 0; tries < 2; tries++) {
    int before = r.load(STATE, orders.state_load);
    if (before & CHANGE) return false;
    found->n = found->moved = 0;
    find_nodes(r, before & HEAD, orders.node_load, found);
    for (auto e : {ENTRY0, ENTRY1}) {
      int i = r.load(e, orders.entry_load);
      found->n += i == KEY;
      found->moved += i == MOVED;
    }
    if (orders.committed_before_check) found->committed = r.load(COMMITTED, orders.committed_load);
    bool same = r.load(STATE, RELAXED) == before || !orders.check_state;
    if (!orders.committed_before_check) found->committed = r.load(COMMITTED, orders.committed_load);
    if (same) return true;
  }
  return false;
}

static Found find(Reader &r, const Writer &w) {
  Found found;
  if (find_unlocked(r, &found)) return found;
  r.lock(w);
  found.n = found.moved = 0;
  find_nodes(r, r.load(STATE, RELAXED) & HEAD, RELAXED, &found);
  for (auto e : {ENTRY0, ENTRY1}) {
    int i = r.load(e, RELAXED);
    found.n += i == KEY;
    found.moved += i == MOVED;
  }
  found.committed = r.load(COMMITTED, RELAXED);
  return found;
}

// The reader adds a pin, has a fence and loads the state.  The writer changes the state, has a fence and loads the pin.
// Of two seq_cst fences one is first.  If it is that of the writer then the reader sees what was stored before it, which
// is in reuse_view.  If it is that of the reader then the writer sees the pin, and waits.  Returns whether it does.
static View reuse_view;
static bool pin(Reader &r) {
  bool fences = orders.pin_fence == SYNC && orders.reuse_fence == SYNC;
  if (choices.choose(2)) return fences;
  if (fences) r.view = join(r.view, reuse_view);
  return false;
}

struct Test {
  const char *name;
  std::function<void(Writer &)> writer;
  std::function<bool(Reader &, const Writer &)> reader;  // returns false on a failure
};

static const std::vector<Test> tests = {
    {"a key which always exists moves from the lookaside to one entry, and then to another, and its node is reused",
     [](Writer &w) {
       init(w, 1, OTHER, EMPTY, KEY);
       change(w, [&] {
         w.store(ENTRY1, KEY, orders.entry_store);
         set_head(w, 0);
       });
       change(w, [&] {
         w.store(ENTRY0, KEY, orders.entry_store);
         w.store(ENTRY1, OTHER, orders.entry_store);
         w.store(NODE1, OTHER, orders.node_store);
         set_head(w, 1);
       });
     },
     [](Reader &r, const Writer &w) { return find(r, w).n == 1; }},
    {"a key which is always in the lookaside, as the node before it is removed and then used at the end of the list",
     [](Writer &w) {
       init(w, 1, OTHER, EMPTY, OTHER, 2, KEY);
       change(w, [&] {
         set_head(w, 2);
         w.store(NEXT1, 0, orders.node_store);
       });
       change(w, [&] { w.store(NEXT2, 1, orders.node_store); });
     },
     [](Reader &r, const Writer &w) { return find(r, w).n == 1; }},
    {"a node is removed from one sector, and used by another for the same key",
     [](Writer &w) {
       init(w, 1, OTHER, EMPTY, OTHER);
       change(w, [&] { set_head(w, 0); });
       w.store(NODE1, KEY, orders.node_store);
     },
     [](Reader &r, const Writer &w) { return !find(r, w).n; }},
    {"an entry is removed before the position is that of the next pass, for which it would seem to be valid",
     [](Writer &w) {
       init(w, 0, KEY, OTHER);
       w.store(COMMITTED, 1, orders.committed_store);  // the end of the previous one
       change(w, [&] { w.store(ENTRY0, EMPTY, orders.entry_store); });
       w.store(COMMITTED, 2, orders.committed_store);
     },
     [](Reader &r, const Writer &w) {
       Found f = find(r, w);
       return !f.n || f.committed != 2;
     }},
    {"an entry is added after the position has passed it, so is not taken for one which was not written",
     [](Writer &w) {
       init(w, 0, EMPTY, OTHER);
       w.store(COMMITTED, 1, orders.committed_store);
       change(w, [&] { w.store(ENTRY0, KEY, orders.entry_store); });
     },
     [](Reader &r, const Writer &w) {
       Found f = find(r, w);
       return !f.n || f.committed;
     }},
    {"a value which is written and then read by the same thread, as others change the sector",
     [](Writer &w) {
       init(w, 0, EMPTY, OTHER);
       change(w, [&] {
         w.store(NODE1, KEY, orders.node_store);
         set_head(w, 1);
       });
       change(w, [&] {
         w.store(ENTRY0, KEY, orders.entry_store);
         set_head(w, 0);
       });
     },
     [](Reader &r, const Writer &w) {
       r.view = join(r.view, w.unlocked[1]);
       r.section = 1;
       return find(r, w).n == 1;
     }},
    {"a record is only read once it is complete, in a buffer which had another",
     [](Writer &w) {
       init(w, 0, OTHER, EMPTY);
       w.init(MAGIC, 1);
       w.init(RECORD, 0);
       w.store(MAGIC, 0, RELAXED);
       change(w, [&] {
         w.store(NODE1, KEY, orders.node_store);
         set_head(w, 1);
       });
       w.store(RECORD, 1, RELAXED);
       w.store(MAGIC, 1, orders.magic_store);
     },
     [](Reader &r, const Writer &w) {
       return !find(r, w).n || !r.load(MAGIC, orders.magic_load) || r.load(RECORD, RELAXED) == 1;
     }},
    {"a record which is moved is always found once, and if its old position had been passed before the lookup then the copy",
     [](Writer &w) {
       init(w, 0, OTHER, KEY);
       w.init(MAGIC, 0);
       w.init(RECORD, 0);
       w.init(SUBMITTED, 0);
       change(w, [&] {  // one node for the two, as these are added and removed together
         w.store(NODE1, KEY, orders.node_store);
         set_head(w, 1);
       });
       w.store(RECORD, 1, RELAXED);
       w.store(MAGIC, 1, orders.magic_store);
       change(w, [&] {
         w.store(ENTRY1, MOVED, orders.entry_store);
         set_head(w, 0);
       });
       w.store(SUBMITTED, 1, orders.submitted_store);
     },
     [](Reader &r, const Writer &w) {
       bool passed = r.load(SUBMITTED, orders.submitted_load);
       Found f = find(r, w);
       if (f.moved) return f.moved == 1 && !f.n;
       if (f.n == 2 && r.load(MAGIC, orders.magic_load)) return r.load(RECORD, RELAXED) == 1;
       return (f.n == 1 || f.n == 2) && !passed;  // the old one
     }},
    {"a value which is replaced while in the lookaside, and then written, is always found once",
     [](Writer &w) {
       init(w, 1, OTHER, EMPTY, KEY, 0, KEY);
       w.init(MAGIC, 0);
       w.init(RECORD, 0);
       change(w, [&] { w.store(NEXT1, 2, orders.node_store); });  // the second is for the new one
       w.store(RECORD, 1, RELAXED);
       w.store(MAGIC, 1, orders.magic_store);
       change(w, [&] {
         w.store(ENTRY1, KEY, orders.entry_store);
         set_head(w, 2);
       });
       change(w, [&] {
         w.store(ENTRY1, MOVED, orders.entry_store);
         set_head(w, 0);
       });
     },
     [](Reader &r, const Writer &w) {
       Found f = find(r, w);
       if (f.moved) return f.moved == 1 && !f.n;
       if (f.n == 2 && r.load(MAGIC, orders.magic_load)) return r.load(RECORD, RELAXED) == 1;
       return f.n == 1 || f.n == 2;  // the old one
     }},
    {"a write buffer is not reused while a record is being read from it",
     [](Writer &w) {
       init(w, 1, OTHER, EMPTY, KEY);
       w.init(RECORD, 0);
       change(w, [&] { set_head(w, 0); });
       reuse_view = w.view;
       w.store(RECORD, 1, RELAXED);
     },
     [](Reader &r, const Writer &) {
       int before = r.load(STATE, orders.state_load);
       if (before != 1 || r.load(NODE1, orders.node_load) != KEY) return true;
       bool waits = orders.pin_before_check && pin(r);
       if (r.load(STATE, RELAXED) != before && orders.check_state) return true;  // it is not used
       if (!orders.pin_before_check) waits = pin(r);
       // If the writer waits then the buffer is reused after the unpin, which it synchronizes with.
       return (waits && orders.unpin == SYNC) || !r.load(RECORD, RELAXED);
     }},
    {"data which is overwritten, where the disk itself is taken to have no ordering at all",
     [](Writer &w) {
       w.init(SUBMITTED, 0);
       w.init(DISK, 0);
       w.store(SUBMITTED, 1, RELAXED);
       if (orders.write_fence == SYNC) w.release_fence();
       w.store(DISK, 1, RELAXED);
     },
     [](Reader &r, const Writer &) {
       int data = r.load(DISK, RELAXED);
       if (orders.read_fence == SYNC) r.acquire_fence();
       return r.load(SUBMITTED, RELAXED) || !data;
     }},
};

// Returns the tests which fail.
static std::string run(uint64_t *runs) {
  std::string failed;
  for (size_t i = 0; i < tests.size(); i++) {
    for (auto &s : stores) s.clear();
    Writer w;
    tests[i].writer(w);
    choices = Choices();
    do {
      Reader r;
      ++*runs;
      if (!tests[i].reader(r, w)) {
        failed += (failed.empty() ? "" : ", ") + std::to_string(i + 1);
        break;
      }
    } while (choices.advance());
  }
  return failed;
}

int main() {
  uint64_t runs = 0;
  for (size_t i = 0; i < tests.size(); i++) printf("%zu: %s\n", i + 1, tests[i].name);
  std::string failed = run(&runs);
  bool ok = failed.empty();
  printf("%s: all tests, %llu cases%s%s\n", ok ? "PASS" : "FAIL", (unsigned long long)runs, ok ? "" : ", failed ",
         failed.c_str());
  auto weaken = [&](const char *name, std::function<void()> f) {
    f();
    std::string failed = run(&runs);
    printf("%s: %s %s\n", failed.empty() ? "FAIL" : "PASS", name,
           failed.empty() ? "was not found" : ("is found by " + failed).c_str());
    ok = ok && !failed.empty();
    orders = Orders();
  };
  weaken("relaxed store of entries", [] { orders.entry_store = RELAXED; });
  weaken("relaxed load of entries", [] { orders.entry_load = RELAXED; });
  weaken("relaxed store of the state after a change", [] { orders.state_end = RELAXED; });
  weaken("relaxed first load of the state", [] { orders.state_load = RELAXED; });
  weaken("relaxed store of the committed position", [] { orders.committed_store = RELAXED; });
  weaken("relaxed load of the committed position", [] { orders.committed_load = RELAXED; });
  weaken("no fence before writing to disk", [] { orders.write_fence = RELAXED; });
  weaken("no fence after reading from disk", [] { orders.read_fence = RELAXED; });
  weaken("relaxed store of nodes in the lookaside", [] { orders.node_store = RELAXED; });
  weaken("relaxed load of nodes in the lookaside", [] { orders.node_load = RELAXED; });
  weaken("relaxed store on completing a record", [] { orders.magic_store = RELAXED; });
  weaken("relaxed load of whether a record is complete", [] { orders.magic_load = RELAXED; });
  weaken("relaxed store of the submitted position", [] { orders.submitted_store = RELAXED; });
  weaken("relaxed load of the submitted position before a lookup", [] { orders.submitted_load = RELAXED; });
  weaken("no fence after pinning a buffer", [] { orders.pin_fence = RELAXED; });
  weaken("no fence before checking for pins", [] { orders.reuse_fence = RELAXED; });
  weaken("relaxed unpin", [] { orders.unpin = RELAXED; });
  weaken("not checking the state", [] { orders.check_state = false; });
  weaken("loading the committed position after checking the state", [] { orders.committed_before_check = false; });
  weaken("pinning a buffer after checking the state", [] { orders.pin_before_check = false; });
  return !ok;
}
