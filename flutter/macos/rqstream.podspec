#
# Ships the Rust server as an embedded framework, so CocoaPods copies and
# codesigns it into Runner.app/Contents/Frameworks. The Dart side loads it
# with dart:ffi; there is no Swift code.
#
# StreamServer.framework is a build artefact, not checked in. Build it first:
#   make macos        (at the repo root)
#
Pod::Spec.new do |s|
  s.name             = 'rqstream'
  s.version          = '0.1.0'
  s.summary          = 'Stream torrents over local HTTP (librqbit).'
  s.description      = <<-DESC
Universal (arm64 + x86_64) build of the rqstream server, loaded with dart:ffi
and driven over its local HTTP API.
                       DESC
  s.homepage         = 'https://github.com/kipkiruitoo/rqstream'
  s.license          = { :type => 'MIT OR Apache-2.0', :file => '../../LICENSE-MIT' }
  s.author           = 'rqstream contributors'
  s.source           = { :path => '.' }

  s.platform              = :osx, '10.15'
  s.vendored_frameworks   = 'Frameworks/StreamServer.framework'
end
