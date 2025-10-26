#pragma once

#include <stdexcept>

namespace spawn_coro::bad_alloc {
	struct BadAlloc : public std::runtime_error {
		BadAlloc() noexcept
		: std::runtime_error{"spawn_coro: promise object allocation failure."}
		{}
	};
}