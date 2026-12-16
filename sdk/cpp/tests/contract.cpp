#include "../examples/resources/contract.hpp"
#include <cassert>
#include <cordis/cordis.hpp>

template <typename F> void rejected(F action, const std::string &path) {
  try {
    action();
    assert(false);
  } catch (const std::exception &e) {
    assert(std::string(e.what()).find(path) != std::string::npos);
  }
}
void raw_business_audit() {
  using cordis::Validation;
  const cordis::protobuf::Schema schema("google.protobuf.Value", cordis::contract::runtime_schema);
  const std::string bodies[] = {
      std::string{42, 11, 10, 9, 10, 1, 'k', 18, 2, 8, 0, 120, 120},
      std::string{42, 2, 120, 120, 8, 0}};
  for (const auto &bytes : bodies) {
    const cordis::Message body(bytes);
    for (auto policy : {Validation::Contract, Validation::Checked}) {
      (void)cordis::protobuf::decode_binary<google::protobuf::Value>(body, policy);
      schema.check(body, policy);
    }
    rejected([&] { (void)cordis::protobuf::decode_binary<google::protobuf::Value>(body, Validation::Audit); }, "undeclared protobuf field");
    rejected([&] { schema.check(body, Validation::Audit); }, "undeclared protobuf field");
  }
  schema.check(cordis::Message(std::string{42, 9, 10, 7, 10, 1, 'k', 18, 2, 8, 0}), Validation::Audit);
}
void portable_schemas() {
  using cordis::protobuf::Schema;
  google::protobuf::FileDescriptorSet files;
  auto encoded = [&] { return absl::Base64Escape(files.SerializeAsString()); };
  Schema("google.protobuf.Value", encoded());
  rejected([&] { Schema("cordis.data.Unit", encoded()); }, "unknown");
  auto *file = files.add_file();
  file->set_name("trial.proto");
  file->set_package("demo");
  file->set_syntax("proto3");
  file->add_dependency("google/protobuf/timestamp.proto");
  file->add_message_type()->set_name("Original");
  Schema("demo.Original", encoded());
  rejected([&] { Schema("google.protobuf.Timestamp", encoded()); }, "non-data");
  files.add_file()->CopyFrom(*file);
  rejected([&] { Schema("demo.Original", encoded()); }, "duplicate");
  files.mutable_file(1)->mutable_message_type(0)->set_name("Replacement");
  rejected([&] { Schema("demo.Original", encoded()); }, "duplicate");
  files.mutable_file(1)->set_name("google/protobuf/own.proto");
  rejected([&] { Schema("demo.Original", encoded()); }, "reserved");
  // Equal Base64 lengths can represent three different decoded sizes.
  for (int bytes : {1048575, 1048576, 1048577, 1048578}) {
    google::protobuf::FileDescriptorSet padded;
    padded.GetReflection()->MutableUnknownFields(&padded)->AddLengthDelimited(
        2, std::string(bytes - 4, 'x'));
    assert(padded.ByteSizeLong() == static_cast<std::size_t>(bytes));
    auto check = [&] {
      Schema("google.protobuf.Value",
             absl::Base64Escape(padded.SerializeAsString()));
    };
    if (bytes > 1048576)
      rejected(check, "invalid schema");
    else
      check();
  }
}
int main() {
  raw_business_audit();
  portable_schemas();
  using namespace cordis::contract;
  auto a = value_interface(true), b = a;
  a["capabilities"] = {"clock", "log"};
  b["capabilities"] = {"log", "clock"};
  compare(a, b);
  auto counter = example::resources::counter_interface(), changed = counter;
  changed["resources"]["value"]["counter"]["methods"]["value"]["add"]["args"]
         ["message"] = "google.protobuf.StringValue";
  rejected([&] { compare(counter, changed); }, "add.args");
  rejected([&] { normalize(nullptr); }, "interface");
  b["capabilities"] = {"clock", "clock"};
  rejected([&] { normalize(b); }, "duplicate");
  changed = counter;
  changed["resources"]["value"]["counter"]["release"] = "never";
  rejected([&] { normalize(changed); }, "lifecycle");
  auto raw = value_interface(true);
  raw["methods"]["value"]["args"]["message"] = "google.protobuf.Int64Value";
  const Prepared prepared(std::move(raw));
  const auto &method = operation(prepared.schema.at("methods"), "call");
  const auto &resource = operation(prepared.schema.at("resources"), "open");
  assert(&prepared.root(method.at("result")) ==
         &prepared.root(resource.at("args")));
  const auto &integer = method.at("args");
  prepared.check(integer, "9223372036854775807", "args");
  rejected([&] { prepared.check(integer, "9223372036854775808", "args"); },
           "args");
  rejected([&] { prepared.check(integer, 1.5, "args"); }, "args");
  const cordis::Message bad(std::string("\x80", 1));
  prepared.check(integer, bad, "args", cordis::Validation::Contract);
  rejected([&] { prepared.check(integer, bad, "args"); }, "args");
}
