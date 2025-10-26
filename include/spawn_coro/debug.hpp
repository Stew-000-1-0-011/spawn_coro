#pragma once

#include <format>
#include <iostream>
#include <syncstream>
namespace spawn_coro::debug {
	template<class ... Args_>
	inline void dbg(std::format_string<Args_...> fmt, Args_&& ... args) {
		std::osyncstream{std::cout} << std::format(fmt, std::forward<decltype(args)>(args) ...) << std::endl;
	}
}