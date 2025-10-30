#pragma once

#include <atomic>
#include <coroutine>
#include <exception>
#include <optional>
#include <type_traits>
#include <utility>

#include "bad_alloc.hpp"
#include "stdtypes.hpp"

namespace spawn_coro::spawn_coro::detail {
	template<class T_>
	concept spawner = requires(T_ x, std::coroutine_handle<> h) {
		typename T_::Task;
		{T_::Task::from_handle(std::move(h))} noexcept;
		requires requires(T_::Task t) {
			{x.spawn(std::move(t))} noexcept;
		};
		requires std::is_nothrow_move_constructible_v<T_>;
	};

	template<spawner Spawner_, class Ret_>
	struct SpawnCoro;

	template<class Ret_>
	struct ReturnValueVoid {
		std::optional<Ret_> v{};

		void return_value(this ReturnValueVoid& self, Ret_&& v) {
			self.v = std::move(v);
		}
	};

	template<>
	struct ReturnValueVoid<void> {
		void return_void() noexcept {}
	};

	enum class AwaitedDone : u8 {
		NotYat,
		Awaited,
		Done,
	};

	template<class SpawnPromiseType_>
	struct SpawnSuspend final {
		SpawnPromiseType_ * p;

		auto await_ready() noexcept -> bool {
			return false;
		}

		void await_suspend(std::coroutine_handle<>) noexcept {
			std::atomic<AwaitedDone>& flag = this->p->awaited_done_flag;
			AwaitedDone expected = flag.load(std::memory_order::relaxed);
			AwaitedDone desired;
			bool cas_success{true};
			do {
				switch(expected) {
					case AwaitedDone::NotYat:
					desired = AwaitedDone::Done;
					break;
					case AwaitedDone::Awaited: [[fallthrough]];
					case AwaitedDone::Done:
					cas_success = false;
					goto cas_end;
				}
			} while(!flag.compare_exchange_weak(expected, desired, std::memory_order::acq_rel));

			cas_end:
			if(cas_success || expected == AwaitedDone::Done) return;

			std::atomic<std::coroutine_handle<>>& caller = this->p->caller;
			std::coroutine_handle<> old = caller.load(std::memory_order::acquire);
			while(old == std::coroutine_handle<>{nullptr}) {
				caller.wait(std::coroutine_handle<>{nullptr}, std::memory_order::acquire);
				old = caller.load(std::memory_order::acquire);
			}
			this->p->spa.spawn(SpawnPromiseType_::Spawner::Task::from_handle(std::move(old)));
		}
		
		void await_resume() noexcept {}
	};

	template<spawner Spawner_, class Ret_>
	struct SpawnPromiseType final : ReturnValueVoid<Ret_> {
		using Spawner = Spawner_;
		using Ret = Ret_;

		Spawner_ spa;
		std::exception_ptr ep{};
		std::atomic<std::coroutine_handle<>> caller{nullptr};
		std::atomic<AwaitedDone> awaited_done_flag{AwaitedDone::NotYat};

		SpawnPromiseType() = default;

		SpawnPromiseType(const Spawner_& spa, auto&& ...) noexcept
		: spa{spa}
		{}

		SpawnPromiseType(auto&& co_self, const Spawner_& spa, auto&& ...) noexcept
		requires (!std::same_as<std::remove_cvref_t<decltype(co_self)>, Spawner_>)
		: spa{spa}
		{}

		static auto get_return_object_on_allocation_failure() noexcept(false) -> SpawnCoro<Spawner_, Ret_> {
			throw bad_alloc::BadAlloc{};
		}

		auto get_return_object() noexcept -> SpawnCoro<Spawner_, Ret_> {
			return SpawnCoro<Spawner_, Ret_>{std::coroutine_handle<SpawnPromiseType>::from_promise(*this)};
		}

		auto initial_suspend() noexcept -> std::suspend_never {return {};}
		auto final_suspend() noexcept -> SpawnSuspend<SpawnPromiseType> {
			return SpawnSuspend<SpawnPromiseType>{this};
		}

		/// @todo
		void unhandled_exception(this SpawnPromiseType& self) noexcept {
			self.ep = std::current_exception();
		}

		auto yield_value(auto&&) noexcept -> std::suspend_always {
			static_assert([]{return false;}, "spawn_coro: SpawnCoro does not supported co_yield.");
		}
	};

	template<spawner Spawner_, class Ret_>
	struct SpawnCoro final {
		using promise_type = SpawnPromiseType<Spawner_, Ret_>;
		std::coroutine_handle<promise_type> handle_of_this;

		auto await_ready() noexcept -> bool {
			auto& promise = this->handle_of_this.promise();
			std::atomic<AwaitedDone>& flag = promise.awaited_done_flag;
			AwaitedDone expected = flag.load(std::memory_order::relaxed);
			AwaitedDone desired;
			do {
				switch(expected) {
					case AwaitedDone::NotYat:
					desired = AwaitedDone::Awaited;
					break;
					case AwaitedDone::Awaited:
					return false;
					case AwaitedDone::Done:
					return true;
				}
			} while(flag.compare_exchange_weak(expected, desired, std::memory_order::acq_rel));
			return false;  // reach if success to CAS, desired == Awaited.
		}

		void await_suspend(this SpawnCoro& self, std::coroutine_handle<> k) noexcept {
			promise_type& p = self.handle_of_this.promise();
			p.caller.store(k, std::memory_order::release);
		}

		auto await_resume(this SpawnCoro& self) noexcept(false) -> Ret_ {
			promise_type& p = self.handle_of_this.promise();
			if(const auto ep = p.ep) {
				self.handle_of_this.destroy();
				std::rethrow_exception(ep);
			}

			if constexpr(!std::same_as<Ret_, void>) {
				auto ret = std::move(*p.v);
				self.handle_of_this.destroy();
				return ret;
			}
			else {
				self.handle_of_this.destroy();
				return;
			}
		}
	};

	struct EndCoro final {
		struct promise_type final {
			static auto get_return_object_on_allocation_failure() noexcept(false) -> EndCoro {
				throw bad_alloc::BadAlloc{};
			}

			auto get_return_object() noexcept -> EndCoro {
				return EndCoro{};
			}

			auto initial_suspend() noexcept -> std::suspend_never {return {};}
			auto final_suspend() noexcept -> std::suspend_never {return {};}

			void unhandled_exception() noexcept {
				std::terminate();
			}

			auto yield_value(auto&&) noexcept -> std::suspend_always {
				static_assert([]{return false;}, "spawn_coro: EndCoro does not supported co_yield.");
			}
		};
	};

	template<spawner Spawner_>
	struct SuspendToSpawn final {
		Spawner_ spa;

		auto await_ready() const noexcept -> bool {
			return false;
		}
		void await_suspend(std::coroutine_handle<> h) {
			spa.spawn(Spawner_::Task::from_handle(std::move(h)));
		}
		void await_resume() const noexcept {}
	};
}

namespace spawn_coro::spawn_coro {
	using detail::spawner;
	using detail::SpawnCoro;
	using detail::SuspendToSpawn;
	using detail::EndCoro;
}
