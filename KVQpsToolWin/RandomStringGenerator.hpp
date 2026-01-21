#pragma once

#include <string>
#include <random>
#include <cstddef>
#include <stdexcept>
#include <chrono>


//ChatGpt
class RandomStringGenerator {
public:
	RandomStringGenerator(
		std::size_t minLen,
		std::size_t maxLen,
		std::string charset =
		"0123456789"
		"ABCDEFGHIJKLMNOPQRSTUVWXYZ"
		"abcdefghijklmnopqrstuvwxyz"
	    "\r\n\t\0")
		: minLen_(minLen)
		, maxLen_(maxLen)
		, charset_(std::move(charset))
	{
		if (minLen_ > maxLen_ || charset_.empty()) {
			throw std::invalid_argument("Invalid RandomStringGenerator config");
		}
	}

	std::string operator()() const {
		auto& rng = rng_();

		std::uniform_int_distribution<std::size_t> lenDist(minLen_, maxLen_);
		std::uniform_int_distribution<std::size_t> chDist(0, charset_.size() - 1);

		const size_t len = lenDist(rng);

		std::string s;
		s.reserve(len);

		for (std::size_t i = 0; i < len; ++i) {
			s.push_back(charset_[chDist(rng)]);
		}

		return s;
	}

private:
	static std::mt19937& rng_() {
		static thread_local std::mt19937 rng{ std::random_device{}() };
		return rng;
	}

private:
	size_t minLen_;
	size_t maxLen_;
	std::string charset_;
};

class Timer
{
public:
	Timer() 
	{
		_startTime = std::chrono::steady_clock::now();
	};
	size_t duration()const
	{
		auto now = std::chrono::steady_clock::now();
		auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now - _startTime);
		return ms.count();
	}
	void reset() { _startTime = std::chrono::steady_clock::now(); };
	void* operator new(size_t) = delete;
private:
	std::chrono::steady_clock::time_point _startTime;
};