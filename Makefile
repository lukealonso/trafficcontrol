PREFIX ?= /usr/local
BINDIR ?= $(PREFIX)/bin
DESTDIR ?=
PROGRAM := trafficcontrol
PROFILE ?= release
CARGO ?= cargo
ifeq ($(PROFILE),release)
CARGO_BUILD_ARGS := --release
else
CARGO_BUILD_ARGS :=
endif
BUILD_DIR := target/$(PROFILE)
BUILD_BIN := $(BUILD_DIR)/$(PROGRAM)
INSTALL_PATH := $(DESTDIR)$(BINDIR)/$(PROGRAM)

.PHONY: build install uninstall clean

build:
	$(CARGO) build $(CARGO_BUILD_ARGS)

install: build
	install -d "$(DESTDIR)$(BINDIR)"
	install -m 0755 "$(BUILD_BIN)" "$(INSTALL_PATH)"

uninstall:
	rm -f "$(INSTALL_PATH)"

clean:
	$(CARGO) clean
