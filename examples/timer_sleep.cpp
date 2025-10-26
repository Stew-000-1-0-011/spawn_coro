#include <chrono>
#include <coroutine>
#include <iostream>
#include <print>
#include <syncstream>
#include <thread>

#include "spawn_coro/spawn_coro.hpp"
#include "spawn_coro/work_steal_executor.hpp"

using namespace std::chrono_literals;
using namespace spawn_coro::stdtypes;
namespace coro = spawn_coro::spawn_coro;
namespace executor = spawn_coro::work_steal_executor;

template<coro::spawner Spawner_>
struct TimerAwaitable final {
	std::chrono::system_clock::time_point start;
	std::chrono::duration<double> d;
	Spawner_ spa;
	
	static auto make(const Spawner_& spa, std::chrono::duration<double> d) -> TimerAwaitable {
		return TimerAwaitable{std::chrono::system_clock::now(), d, spa};
	}

	auto await_ready() -> bool {
		const auto now = std::chrono::system_clock::now();
		return now - this->start >= this->d;
	}

	void await_suspend(std::coroutine_handle<> h) {
		std::jthread th{[start = this->start, d = this->d, spa = this->spa, h] mutable {
			const auto now = std::chrono::system_clock::now();
			const auto rest_d = d - (now - start);
			if(rest_d > 0s) {
				std::this_thread::sleep_for(rest_d);
			}
			spa.spawn(Spawner_::Task::from_handle(std::move(h)));
		}};
		th.detach();
	}

	void await_resume() {}
};

void sync_println(auto&& ... args) {
	std::osyncstream osyncout{std::cout};
	std::println(osyncout, "{}", std::forward<decltype(args)>(args) ...);
}

template<class Ret_>
using Coro = coro::SpawnCoro<executor::Spawner, Ret_>;

template<coro::spawner Spawner_>
auto f(const Spawner_& spa) -> Coro<int> {
	sync_println("f head.");
	co_await TimerAwaitable<Spawner_>::make(spa, 2s);
	sync_println("Hello Coroutine f!");
	co_return 42;
}


template<coro::spawner Spa_>
auto g(const Spa_& spawner, std::atomic<bool>& is_end) -> Coro<void> {
	sync_println("g head.");
	sync_println(std::format("f() is {}.", co_await f(spawner)));

	is_end = true;
	is_end.notify_all();
}

template<coro::spawner Spa_>
auto h(const Spa_& spa, std::atomic<bool>& is_end) -> Coro<void> {
	sync_println("h head.");
	u32 i = 0;

	while(!is_end.load()) {
		sync_println(std::format("{}...", ++i));
		co_await TimerAwaitable<Spa_>::make(spa, 100ms);
	}
}


auto main() -> int {
	executor::WorkStealExecutor exe(4);  // スレッド数

	// メインスレッドの待機用、将来的にはユーザーが書かなくて済む
	// ゆくゆくは`exe.wait_until_running()`みたいな関数を実装予定
	std::atomic<bool> is_end{false};

	// is_endが要らないなら、`exe.add(g)`等できる
	exe.add([&is_end](const executor::Spawner& spa) -> Coro<void> {
		return g(spa, is_end);
	});
	exe.add([&is_end](const executor::Spawner& spa) -> Coro<void> {
		return h(spa, is_end);
	});

	// ゆくゆくは不要
	while(!is_end) {
		is_end.wait(false);
	}
	exe.request_stop();

	return 0;
}
