MODULE=hashdb
# debug symbols
DEBUG=1
# -O3, disable with "make OPTIMIZE="
OPTIMIZE=1
# use all the features of this CPU, the library may not run on others
#NATIVE=1
#PROFILE=1
#USE_GC=1
#LEAK_DETECT=1
#USE_READLINE=1
#USE_EDITLINE=1
#VALGRIND=1

MAJOR=1
MINOR=0

ifndef CXX
CXX = g++
endif

ifndef PREFIX
PREFIX=/usr/local
endif

.PHONY: all install test bench clean realclean

OS_TYPE = $(shell uname -s | \
  awk '{ split($$1,a,"_"); printf("%s", a[1]);  }')
OS_VERSION = $(shell uname -r | \
  awk '{ split($$1,a,"."); sub("V","",a[1]); \
  printf("%d%d%d",a[1],a[2],a[3]); }')
ARCH = $(shell uname -m)
ifeq ($(ARCH),i386)
  ARCH = x86
endif
ifeq ($(ARCH),i486)
  ARCH = x86
endif
ifeq ($(ARCH),i586)
  ARCH = x86
endif
ifeq ($(ARCH),i686)
  ARCH = x86
endif

ifeq ($(ARCH),x86)
ifneq ($(OS_TYPE),Darwin)
# Darwin lies
  CFLAGS += -DHAS_32BIT=1
endif
endif

ifeq ($(OS_TYPE),Darwin)
  AR_FLAGS = crvs
else
  AR_FLAGS = crv
endif

ifeq ($(OS_TYPE),CYGWIN)
#GC_CFLAGS += -L/usr/local/lib
else
ifeq ($(OS_TYPE),Darwin)
GC_CFLAGS += -I/usr/local/include
else
GC_CFLAGS += -I/usr/local/include
LIBS += -lrt -lpthread
endif
endif

ifdef USE_GC
CFLAGS += -DUSE_GC ${GC_CFLAGS}
LIBS += -lgc
endif
ifdef LEAK_DETECT
CFLAGS += -DLEAK_DETECT  ${GC_CFLAGS}
LIBS += -lleak
endif

ifdef USE_READLINE
ifeq ($(OS_TYPE),Linux)
  CFLAGS += -DUSE_READLINE
  LIBS += -lreadline
endif
ifeq ($(OS_TYPE),CYGWIN)
  CFLAGS += -DUSE_READLINE
  LIBS += -lreadline
endif
endif
ifdef USE_EDITLINE
ifeq ($(OS_TYPE),Linux)
  CFLAGS += -DUSE_EDITLINE
  LIBS += -leditline
endif
ifeq ($(OS_TYPE),CYGWIN)
  CFLAGS += -DUSE_EDITLINE
  LIBS += -ledit -ltermcap
endif
endif

BUILD_VERSION = $(shell git show-ref 2> /dev/null | head -1 | cut -d ' ' -f 1)
VERSIONCFLAGS += -DMAJOR_VERSION=$(MAJOR) -DMINOR_VERSION=$(MINOR) -DBUILD_VERSION=\"$(BUILD_VERSION)\"
COMMON_FLAGS += -Wall -Wno-strict-aliasing -MMD -MP
# debug flags
ifdef DEBUG
COMMON_FLAGS += -g -DDEBUG=1
endif
# optimized flags
ifdef OPTIMIZE
COMMON_FLAGS += -O3
endif
ifdef NATIVE
COMMON_FLAGS += -march=native
endif
ifdef PROFILE
COMMON_FLAGS += -pg
endif
ifdef VALGRIND
COMMON_FLAGS += -DVALGRIND_TEST
endif

COMMON_FLAGS += $(CFLAGS)
CFLAGS := $(COMMON_FLAGS)
CXXFLAGS += $(COMMON_FLAGS) -std=c++23


LIBS += -lm

AUX_FILES = $(MODULE)/Makefile $(MODULE)/LICENSE $(MODULE)/README

LIB_SRCS = hashdb.cc prime.cc slice.cc gen.cc batch_reader.cc
LIB_CSRCS = blake3/blake3.c blake3/blake3_portable.c blake3/blake3_dispatch.c

# BLAKE3 selects the version for the CPU when it runs, from those for the architecture.
BLAKE3_X86 = $(filter x86_64 amd64,$(ARCH))
ifeq ($(OS_TYPE),CYGWIN)
BLAKE3_X86 =
endif
ifneq ($(BLAKE3_X86),)
LIB_SSRCS = blake3/blake3_sse2_x86-64_unix.S blake3/blake3_sse41_x86-64_unix.S \
  blake3/blake3_avx2_x86-64_unix.S blake3/blake3_avx512_x86-64_unix.S
else
BLAKE3_FLAGS = -DBLAKE3_NO_SSE2 -DBLAKE3_NO_SSE41 -DBLAKE3_NO_AVX2 -DBLAKE3_NO_AVX512
endif
ifneq ($(filter aarch64 arm64,$(ARCH)),)
LIB_CSRCS += blake3/blake3_neon.c
endif

LIB_OBJS = $(LIB_SRCS:%.cc=%.o) $(LIB_CSRCS:%.c=%.o) $(LIB_SSRCS:%.S=%.o)

TEST_LIB_SRCS = test.cc test_regress.cc test_crash.cc test_model.cc
TEST_LIB_OBJS = $(TEST_LIB_SRCS:%.cc=%.o)

EXECUTABLE_FILES = hashdb-cli
LIBRARY = lib$(MODULE).a
INSTALL_LIBRARIES = lib$(MODULE).a
INCLUDES =
MANPAGES = lib$(MODULE).1

ifeq ($(OS_TYPE),CYGWIN)
EXECUTABLES = $(EXECUTABLE_FILES:%=%.exe)
TEST_EXEC = test_$(MODULE).exe
REGRESS_EXEC = test_regress.exe
CRASH_EXEC = test_crash.exe
MODEL_EXEC = test_model.exe
else
EXECUTABLES = $(EXECUTABLE_FILES)
TEST_EXEC = test_$(MODULE)
REGRESS_EXEC = test_regress
CRASH_EXEC = test_crash
MODEL_EXEC = test_model
endif

ALL_SRCS = $(LIB_SRCS) $(TEST_LIB_SRCS) hashdb-cli.cc bench_lookup.cc
DEPEND_SRCS = $(ALL_SRCS)
DEPS = $(ALL_SRCS:%.cc=%.d) $(LIB_CSRCS:%.c=%.d) $(LIB_SSRCS:%.S=%.d)

all: $(LIBRARY) hashdb-cli test LICENSE.i COPYRIGHT.i

version:
	@echo $(MODULE) $(MAJOR).$(MINOR).$(BUILD_VERSION) '('$(OS_TYPE) $(OS_VERSION)')' $(CXXFLAGS)

version.o: version.cc
	$(CXX) $(CXXFLAGS) $(VERSIONCFLAGS) -c version.cc

# rebuild if the flags may have changed
$(LIB_OBJS) $(TEST_LIB_OBJS) hashdb-cli.o bench_lookup.o: Makefile

%.o: %.c
	$(CC) $(CFLAGS) $(BLAKE3_FLAGS) -c $< -o $@

%.o: %.S
	$(CC) $(CFLAGS) -c $< -o $@

$(LIBRARY):  $(LIB_OBJS)
	ar $(AR_FLAGS) $@ $^

$(TEST_EXEC): test.o $(LIB_OBJS)
	$(CXX) $(CXXFLAGS) -DTEST_LIB=1 test.o $(LDFLAGS) $(LIB_OBJS) -o $@ $(LIBS)

$(REGRESS_EXEC): test_regress.o $(LIB_OBJS)
	$(CXX) $(CXXFLAGS) test_regress.o $(LDFLAGS) $(LIB_OBJS) -o $@ $(LIBS)

$(CRASH_EXEC): test_crash.o $(LIB_OBJS)
	$(CXX) $(CXXFLAGS) test_crash.o $(LDFLAGS) $(LIB_OBJS) -o $@ $(LIBS)

$(MODEL_EXEC): test_model.o
	$(CXX) $(CXXFLAGS) test_model.o $(LDFLAGS) -o $@ $(LIBS)

hashdb-cli: hashdb-cli.o $(LIB_OBJS)
	$(CXX) $(CXXFLAGS) hashdb-cli.o $(LDFLAGS) $(LIB_OBJS) -o $@ $(LIBS)

bench_lookup: bench_lookup.o $(LIB_OBJS)
	$(CXX) $(CXXFLAGS) bench_lookup.o $(LDFLAGS) $(LIB_OBJS) -o $@ $(LIBS)

LICENSE.i: LICENSE
	rm -f LICENSE.i
	cat $< | sed s/\"/\\\\\"/g | sed s/\^/\"/g | sed s/$$/\\\\n\"/g | sed 's/%/%%/g' > $@

COPYRIGHT.i: LICENSE
	rm -f COPYRIGHT.i
	head -1 LICENSE | sed s/\"/\\\\\"/g | sed s/\^/\"/g | sed s/$$/\\\\n\"/g > $@

# does not run the tests
install: $(LIBRARY) $(EXECUTABLES)
	mkdir -p $(DESTDIR)$(PREFIX)/bin $(DESTDIR)$(PREFIX)/lib $(DESTDIR)$(PREFIX)/include/$(MODULE)
	install -m 755 $(EXECUTABLES) $(DESTDIR)$(PREFIX)/bin
	install -m 644 $(LIBRARY) $(DESTDIR)$(PREFIX)/lib
	install -m 644 hashdb.h threadpool.h $(DESTDIR)$(PREFIX)/include/$(MODULE)

test: $(TEST_EXEC) $(REGRESS_EXEC) $(CRASH_EXEC) $(MODEL_EXEC)
	./$(MODEL_EXEC)
	./$(TEST_EXEC)
	./$(REGRESS_EXEC)
	./$(CRASH_EXEC)

# not part of "test", uses all of the CPUs for about 15 seconds
bench: bench_lookup
	./bench_lookup

clean:
	\rm -f *.o *.d blake3/*.o blake3/*.d core *.core *.gmon LICENSE.i COPYRIGHT.i $(EXECUTABLES) $(TEST_EXEC) $(REGRESS_EXEC) $(CRASH_EXEC) $(MODEL_EXEC) bench_lookup

realclean: clean
	\rm -f *.a *.orig *.rej svn-commit.tmp

-include $(DEPS)
