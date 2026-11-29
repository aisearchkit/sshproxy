APP := sshproxy
TARGET := target/release/$(APP)

CARGO := cargo

.PHONY: all build release debug clean install uninstall test fmt clippy check lint-fix

all: release


# Run clippy auto fix before build
lint-fix:
	$(CARGO) fmt
	$(CARGO) clippy --all-targets --all-features --fix --allow-dirty --allow-staged


# Build optimized release binary without mutating the working tree.
release:
	$(CARGO) fmt --all -- --check
	$(CARGO) clippy --all-targets --all-features --locked -- -D warnings
	$(CARGO) test --all-targets --all-features --locked
	$(CARGO) build --release --locked


# Alias for the production release build.
build: release

# Build debug binary
debug:
	$(CARGO) build --locked


# Run tests
test:
	$(CARGO) test --all-targets --all-features --locked


# Run compiler checks
check:
	$(CARGO) check --all-targets --all-features --locked


# Run linter (CI strict mode)
clippy:
	$(CARGO) clippy --all-targets --all-features --locked -- -D warnings


# Format source code
fmt:
	$(CARGO) fmt


# Install binary to ~/.cargo/bin
install: release
	$(CARGO) install --path . --locked --force


# Remove build artifacts
clean:
	$(CARGO) clean
	$(RM) $(APP)-src.zip


# Show binary information
info:
	file $(TARGET)
	size $(TARGET)

# Package source code
dist: clean
	git archive --format=zip --prefix=$(APP)/ -o $(APP)-src.zip HEAD


# Remove the installed binary.
uninstall:
	$(CARGO) uninstall sshproxy
