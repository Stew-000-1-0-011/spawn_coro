#pragma once

#include <cstddef>

#include <memory>
#include <utility>

namespace spawn_coro::lazy {
	template<class T_>
	struct Lazy final {
		alignas(T_) std::byte buf[sizeof(T_)]{};
		bool is_init{false};

		~Lazy() {
			std::destroy_at(reinterpret_cast<T_ *>(this->buf));
		}

		void init(this Lazy& self, auto&& ... args) noexcept(noexcept(T_(std::forward<decltype(args)>(args)...))) {
			std::construct_at(reinterpret_cast<T_ *>(self.buf), std::forward<decltype(args)>(args)...);
			self.is_init = true;
		}

		template<class Self_>
		auto operator->(this Self_&& self) noexcept {
			using cv_copyed_t = std::conditional_t<
				std::is_const_v<std::remove_reference_t<Self_>>
				, const T_
				, T_
			>;
			return reinterpret_cast<cv_copyed_t *>(self.buf);
		}
	};
}