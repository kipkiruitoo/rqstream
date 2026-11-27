# Build the native library and put it where the Flutter plugin expects it.
#
#   make cli        host build of the `rqstream` command-line server
#   make android    libstream_server.so for four ABIs → flutter/android/src/main/jniLibs
#   make macos      universal StreamServer.framework   → flutter/macos/Frameworks
#   make test       Rust and Dart tests
#
# Android needs cargo-ndk (`cargo install cargo-ndk`) and an NDK.

CARGO          ?= cargo
SERVER         := server
TARGET_DIR     := $(SERVER)/target

NDK_VERSION    ?= 27.0.12077973
ANDROID_SDK    ?= $(if $(ANDROID_HOME),$(ANDROID_HOME),$(HOME)/Library/Android/sdk)
NDK_ROOT       ?= $(ANDROID_SDK)/ndk/$(NDK_VERSION)
ANDROID_API    ?= 24
JNI_DIR        := flutter/android/src/main/jniLibs

ANDROID_TARGETS := aarch64-linux-android armv7-linux-androideabi x86_64-linux-android i686-linux-android
ABI_aarch64-linux-android   := arm64-v8a
ABI_armv7-linux-androideabi := armeabi-v7a
ABI_x86_64-linux-android    := x86_64
ABI_i686-linux-android      := x86

MACOS_TARGETS  := aarch64-apple-darwin x86_64-apple-darwin
MACOS_LIB      := libstream_server.dylib
MACOS_OUT      := $(TARGET_DIR)/universal-apple-darwin/release
MACOS_FW_NAME  := StreamServer
MACOS_FW       := flutter/macos/Frameworks/$(MACOS_FW_NAME).framework

.PHONY: cli android android-abi macos macos-lib test clean

cli:
	cd $(SERVER) && $(CARGO) build --release --bin rqstream
	@echo "→ $(TARGET_DIR)/release/rqstream"

## Android: every ABI, or one with `make android-abi T=aarch64-linux-android`
android:
	@for t in $(ANDROID_TARGETS); do $(MAKE) --no-print-directory android-abi T=$$t || exit 1; done
	@echo "Done: $(JNI_DIR)"

android-abi:
	@test -n "$(T)" || { echo "usage: make android-abi T=<rust target>"; exit 2; }
	@echo "==> $(T)"
	rustup target add $(T) >/dev/null 2>&1 || true
	cd $(SERVER) && ANDROID_NDK_HOME=$(NDK_ROOT) $(CARGO) ndk --target $(T) --platform $(ANDROID_API) build --release --lib
	@mkdir -p $(JNI_DIR)/$(ABI_$(T))
	cp $(TARGET_DIR)/$(T)/release/libstream_server.so $(JNI_DIR)/$(ABI_$(T))/libstream_server.so

## macOS: universal dylib wrapped in a versioned framework for CocoaPods
macos-lib:
	@for t in $(MACOS_TARGETS); do \
		echo "==> $$t"; \
		rustup target add $$t >/dev/null 2>&1 || true; \
		(cd $(SERVER) && $(CARGO) build --release --target $$t --lib) || exit 1; \
	done
	@mkdir -p $(MACOS_OUT)
	lipo -create $(foreach t,$(MACOS_TARGETS),$(TARGET_DIR)/$(t)/release/$(MACOS_LIB)) \
		-output $(MACOS_OUT)/$(MACOS_LIB)

macos: macos-lib
	@rm -rf $(MACOS_FW)
	@mkdir -p $(MACOS_FW)/Versions/A/Resources
	cp $(MACOS_OUT)/$(MACOS_LIB) $(MACOS_FW)/Versions/A/$(MACOS_FW_NAME)
	install_name_tool -id "@rpath/$(MACOS_FW_NAME).framework/Versions/A/$(MACOS_FW_NAME)" \
		$(MACOS_FW)/Versions/A/$(MACOS_FW_NAME)
	cp flutter/macos/StreamServer-Info.plist $(MACOS_FW)/Versions/A/Resources/Info.plist
	@ln -sfh A $(MACOS_FW)/Versions/Current
	@ln -sfh Versions/Current/$(MACOS_FW_NAME) $(MACOS_FW)/$(MACOS_FW_NAME)
	@ln -sfh Versions/Current/Resources $(MACOS_FW)/Resources
	@lipo -info $(MACOS_FW)/Versions/A/$(MACOS_FW_NAME)
	@echo "Done: $(MACOS_FW)"

test:
	cd $(SERVER) && $(CARGO) test
	cd flutter && flutter test

clean:
	cd $(SERVER) && $(CARGO) clean
	rm -rf $(JNI_DIR) flutter/macos/Frameworks
