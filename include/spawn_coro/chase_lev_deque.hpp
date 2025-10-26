#pragma once

#include <atomic>
#include <bit>
#include <mutex>
#include <optional>
#include <type_traits>
#include <utility>

#include "stdtypes.hpp"

namespace spawn_coro::chase_lev_deque::detail {
	using namespace std::chrono_literals;

	template<class T_, usize n_>
	requires (
		std::is_nothrow_default_constructible_v<T_>
		&& std::is_nothrow_move_constructible_v<T_>
		&& std::is_nothrow_move_assignable_v<T_>
		&& std::is_nothrow_destructible_v<T_>
		&& bool(2 <= n_ && std::popcount(n_) == 1)
	)
	class ChaseLevDeque final {
		T_ buf[n_]{};
		std::atomic<usize> top{1};
		std::atomic<usize> bottom{1};
		std::mutex theif_mtx{};
		// 自スレッド内不変条件: top <= bottom, bottom - top <= n_ - 1, 有効範囲はbuf[top, bottom)
		// マルチスレッドの場合、bottom + 1 == topが観測され得る
		// 仮定: usizeはオーバーフローしない

		// bottomの更新はpush_bottomとpop_bottomのみ -> それぞれの中では値は外部から変わらない

		public:
		ChaseLevDeque() = default;

		// 自身やpop_bottomとは並列に呼ばれ得ない
		// steal_popとは並列に呼ばれ得る
		auto push_bottom(this ChaseLevDeque& self, T_&& v) noexcept -> std::optional<T_> {
			const auto b = self.bottom.load(std::memory_order::relaxed);
			const auto t = self.top.load(std::memory_order::acquire);

			if(b - t >= n_) [[unlikely]] {
				return std::move(v);
			}
			else {
				self.buf[b & n_] = std::move(v);
				self.bottom.store(b + 1, std::memory_order::release);
				return std::nullopt;
			}
		}

		// 自身やpush_bottomとは並列に呼ばれ得ない
		// steal_popとは並列に呼ばれ得る
		auto pop_bottom(this ChaseLevDeque& self) noexcept -> std::optional<T_> {
			const auto b = self.bottom.load(std::memory_order::relaxed) - 1;  // 一度引く
			self.bottom.store(b, std::memory_order::release);
			auto t = self.top.load(std::memory_order::acquire);

			if(t <= b) {
				if(t == b) {  // steal_popと要素を奪い合う
					if(!self.top.compare_exchange_strong(t, t + 1, std::memory_order::acq_rel, std::memory_order::relaxed)) {
						// 盗まれた
						self.bottom.store(b + 1, std::memory_order::release);
						return std::nullopt;
					}
				}
				self.bottom.store(b + 1, std::memory_order::release);
				return std::move(self.buf[b & n_]);
			}
			else {
				self.bottom.store(b + 1, std::memory_order::release);  // ダメだったので戻す
				return std::nullopt;
			}
		}

		// 自身や他関数と並列に呼ばれ得る
		auto steal_top(this ChaseLevDeque& self) noexcept -> std::optional<T_> {
			auto t = self.top.load(std::memory_order::acquire);
			const auto b = self.bottom.load(std::memory_order::acquire);

			if(b <= t) {
				return std::nullopt;
			}
			else {
				if(self.top.compare_exchange_strong(t, t + 1, std::memory_order::release, std::memory_order::relaxed)) {
					return std::move(self.buf[t & n_]);
				}
				else return std::nullopt;
			}
		}
	};
}

namespace spawn_coro::chase_lev_deque {
	using detail::ChaseLevDeque;
}