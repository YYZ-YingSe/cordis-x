#pragma once
#include "contract.hpp"
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>

namespace cordis {
struct InterfaceDefinition : contract::Prepared {
  const std::string digest;
  InterfaceDefinition(Value value, std::string identity)
      : Prepared(std::move(value)), digest(std::move(identity)) {}
};
using InterfaceDescriptor = std::shared_ptr<const InterfaceDefinition>;

namespace detail {
// Owned by one activation, separate from per-object callback storage.
class InterfaceBindings {
  std::mutex mutex_;
  std::map<std::string, std::weak_ptr<const InterfaceDefinition>> confirmed_;

public:
  Value select(const InterfaceDescriptor &definition) {
    {
      std::lock_guard lock(mutex_);
      auto entry = confirmed_.find(definition->digest);
      if (entry != confirmed_.end() && entry->second.lock() == definition)
        return {{"binding", definition->digest}};
    }
    return {{"definition", definition->schema}};
  }
  std::string accept(const InterfaceDescriptor &definition, const Value &reply) {
    auto key = reply.at("reference").get<std::string>();
    if (reply.contains("binding")) {
      if (reply.at("binding") != definition->digest)
        throw std::runtime_error("interface binding mismatch");
      std::lock_guard lock(mutex_);
      confirmed_[definition->digest] = definition;
    }
    return key;
  }
};
} // namespace detail
} // namespace cordis
