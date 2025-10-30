#pragma once

#include <coroutine>
#include <mutex>
#include <optional>
#include <random>
#include <stop_token>
#include <thread>
#include <type_traits>
#include <vector>

#include "chase_lev_deque.hpp"
#include "lazy.hpp"
#include "spawn_coro.hpp"


namespace spawn_coro::work_steal_executor {
	struct Task final {
		std::coroutine_handle<> h;

		static auto from_handle(std::coroutine_handle<>&& h) noexcept -> Task {
			return Task{std::move(h)};
		}
	};

	struct PerThread;
	struct Spawner;
	template<class F_>
	concept spawn_coroutine = requires(F_ f, Spawner spa) {
		requires (requires{{f(spa)};} || requires {{f()};});
	};
	
	struct WorkStealExecutor final {
		std::mutex global_mtx;
		std::stop_source ssrc;
		std::vector<Task> global_que;  // ほんとは並列アクセス可能な連結リストを使うべき
		std::vector<lazy::Lazy<PerThread>> pool;

		inline WorkStealExecutor(const usize pool_size);
		inline ~WorkStealExecutor() noexcept;

		void global_push(this WorkStealExecutor& self, Task&& task) {
			std::unique_lock lck{self.global_mtx};
			self.global_que.push_back(std::move(task));
		}

		auto global_pop(this WorkStealExecutor& self) -> std::optional<Task> {
			std::unique_lock lck{self.global_mtx};
			if(self.global_que.empty()) {
				return std::nullopt;
			}
			else {
				auto ret = std::move(self.global_que.back());
				self.global_que.pop_back();
				return std::optional<Task>{std::in_place, std::move(ret)};
			}
		}

		void request_stop(this WorkStealExecutor& self) {
			self.ssrc.request_stop();
		}

		inline void add(auto&& f) requires spawn_coroutine<std::remove_cvref_t<decltype(f)>>;
	};

	inline static thread_local PerThread * per_thread{nullptr};
	inline static WorkStealExecutor * global{nullptr};

	struct PerThread final {
		chase_lev_deque::ChaseLevDeque<Task, 256> que;
		u32 id;
		std::stop_token stok;
		std::mt19937 rng;
		std::jthread thd;

		PerThread(u32 id, std::stop_token&& stok, u32 rng_seed)
		: que{}
		, id{id}
		, stok{std::move(stok)}
		, rng{rng_seed}
		, thd{}
		{}

		void run() {
			thd = std::jthread{[this, n = global->pool.size()](std::stop_token jstok) {
				per_thread = this;

				while(!this->stok.stop_requested() && !jstok.stop_requested()) {
					if(auto local_task = this->que.pop_bottom()) {
						local_task->h.resume();
					}
					else {  // work-stealing
						const auto target = this->rng() % n;
						for(usize i = 0; i < n; ++i) {
							const auto try_id = (target + i) % n;
							if(try_id == this->id) continue;
							if(auto stealed_task = global->pool[try_id]->que.steal_top()) {
								stealed_task->h.resume();
								break;
							}
						}
					}

					if(auto global_task = global->global_pop()) {
						if(auto ret = this->que.push_bottom(std::move(*global_task))) {
							global->global_push(std::move(*ret));
						}
					}
				}
			}};
		}

		void spawn(Task&& t) {
			if(auto ret = this->que.push_bottom(std::move(t))) {
				global->global_push(std::move(*ret));
			}
		}
	};

	inline WorkStealExecutor::WorkStealExecutor(const usize pool_size)
	: global_mtx{}
	, ssrc{}
	, global_que{}
	, pool(pool_size)
	{
		std::random_device rnd{};
		for(usize i = 0; i < pool_size; ++i) {
			this->pool[i].init(i, this->ssrc.get_token(), rnd());
		}

		global = this;

		for(auto& th : this->pool) {
			th->run();
		}
	}

	inline WorkStealExecutor::~WorkStealExecutor() noexcept {
		for(auto& per_th : this->pool) {
			per_th->thd.request_stop();
			per_th->thd.join();
		}
		global = nullptr;
	}


	struct Spawner final {
		using Task = work_steal_executor::Task;

		// このnoexceptはつまり、global_pushが溢れるときstd::terminateするということ
		void spawn(Task&& t) noexcept {
			if(per_thread) [[likely]] per_thread->spawn(std::move(t));
			else global->global_push(std::move(t));
		}
	};
	static_assert(spawn_coro::spawner<Spawner>, "work_steal_executor::Spawner is not a model of spawn_coro::spawner.");

	inline void WorkStealExecutor::add(auto&& f) requires spawn_coroutine<std::remove_cvref_t<decltype(f)>> {
		if constexpr(requires{{f(Spawner{})};}) {
			[](auto f) -> spawn_coro::EndCoro<Spawner> {
				co_await f(Spawner{});
			}(std::forward<decltype(f)>(f));
		}
		else if constexpr(requires{{f()};}) {
			[](auto f) -> spawn_coro::EndCoro<Spawner> {
				co_await f();
			}(std::forward<decltype(f)>(f));
		}
		else {
			static_assert(false, "argument cannot call with none nor spawner.");
		}
	}
}