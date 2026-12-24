// Checks the memory ordering for reading the index without a lock, which testing on x86 can not as the CPU hides most
// mistakes, and ThreadSanitizer can not as all of the accesses are atomic.
//
// This is a model with the same steps and ordering as Gen::find_unlocked(), SectorWriter, Gen::set_committed(),
// Gen::write_buffer() and Gen::finish_read(), so change it with those.  It tries every value which the C++ memory model
// allows each load to return, however old, and then weakens the ordering of each step in turn, which must fail.
//
// Only one thread at a time writes, and it does not depend on the readers.  So all of its stores can be recorded first,
// each with its "view": the oldest store to each location which can still be loaded by a thread which has synchronized
// with it.  A load may return any store not older than the view of its thread.

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <string>
#include <vector>

enum Location { STATE, ENTRY0, ENTRY1, COMMITTED, LOOKASIDE, SUBMITTED, DISK, LOCATIONS };
enum Order { RELAXED, SYNC };  // the latter is release or acquire
using View = std::array<int, LOCATIONS>;

static View join(View a, const View &b) {
  for (int i = 0; i < LOCATIONS; i++) a[i] = std::max(a[i], b[i]);
  return a;
}

// The ordering of each step.
struct Orders {
  Order entry_store = SYNC, entry_load = SYNC, state_end = SYNC, state_load = SYNC, committed_store = SYNC,
        committed_load = SYNC, write_fence = SYNC, read_fence = SYNC;
  bool check_state = true, committed_before_check = true;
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

const int PENDING = 0xff, CHANGE = 0x100;
const int EMPTY = 0, KEY = 1, OTHER = 2;

static void init(Writer &w, int pending, int e0, int e1) {
  w.init(STATE, pending);
  w.init(ENTRY0, e0);
  w.init(ENTRY1, e1);
  w.init(COMMITTED, 0);
  w.init(LOOKASIDE, pending);
}

// SectorWriter
static void change(Writer &w, const std::function<void()> &f) {
  w.lock();
  w.store(STATE, w.load(STATE) + CHANGE, RELAXED);
  f();
  w.store(STATE, w.load(STATE) + CHANGE, orders.state_end);
  w.unlock();
}

struct Found {
  int n, committed;
};

static bool find_unlocked(Reader &r, Found *found) {
  for (int tries = 0; tries < 2; tries++) {
    int before = r.load(STATE, orders.state_load);
    if (before & (CHANGE | PENDING)) return false;
    found->n = 0;
    for (auto e : {ENTRY0, ENTRY1}) found->n += r.load(e, orders.entry_load) == KEY;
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
  found.n = r.load(LOOKASIDE, RELAXED);
  for (auto e : {ENTRY0, ENTRY1}) found.n += r.load(e, RELAXED) == KEY;
  found.committed = r.load(COMMITTED, RELAXED);
  return found;
}

struct Test {
  const char *name;
  std::function<void(Writer &)> writer;
  std::function<bool(Reader &, const Writer &)> reader;  // returns false on a failure
};

static const std::vector<Test> tests = {
    {"a key which always exists moves from the lookaside to one entry, and then to another",
     [](Writer &w) {
       init(w, 1, OTHER, EMPTY);
       change(w, [&] {
         w.store(ENTRY1, KEY, orders.entry_store);
         w.store(STATE, w.load(STATE) - 1, RELAXED);
         w.store(LOOKASIDE, 0, RELAXED);
       });
       change(w, [&] {
         w.store(ENTRY0, KEY, orders.entry_store);
         w.store(ENTRY1, OTHER, orders.entry_store);
       });
     },
     [](Reader &r, const Writer &w) { return find(r, w).n == 1; }},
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
         w.store(STATE, w.load(STATE) + 1, RELAXED);
         w.store(LOOKASIDE, 1, RELAXED);
       });
       change(w, [&] {
         w.store(ENTRY0, KEY, orders.entry_store);
         w.store(STATE, w.load(STATE) - 1, RELAXED);
         w.store(LOOKASIDE, 0, RELAXED);
       });
     },
     [](Reader &r, const Writer &w) {
       r.view = join(r.view, w.unlocked[1]);
       r.section = 1;
       return find(r, w).n == 1;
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
  weaken("not checking the state", [] { orders.check_state = false; });
  weaken("loading the committed position after checking the state", [] { orders.committed_before_check = false; });
  return !ok;
}
