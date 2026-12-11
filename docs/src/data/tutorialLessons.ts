import type { TutorialChapter, TutorialLesson } from '../lib/tutorial/types';
import { TUTORIAL_LESSONS_PART1 } from './tutorialLessons1';
import { TUTORIAL_LESSONS_PART2 } from './tutorialLessons2';
import { TUTORIAL_LESSONS_PART3 } from './tutorialLessons3';
import { TUTORIAL_LESSONS_PART4 } from './tutorialLessons4';

export const TUTORIAL_LESSONS: TutorialLesson[] = [
  ...TUTORIAL_LESSONS_PART1,
  ...TUTORIAL_LESSONS_PART2,
  ...TUTORIAL_LESSONS_PART3,
  ...TUTORIAL_LESSONS_PART4,
];

export const TUTORIAL_CHAPTERS: TutorialChapter[] = [
  { id: 'foundations', title: '1. Foundations', lessons: [1, 2, 3, 4] },
  { id: 'reliability', title: '2. Reliability', lessons: [5, 6, 7, 8] },
  { id: 'scale-control', title: '3. Scale & Control', lessons: [9, 10, 11, 12] },
  { id: 'ai-gpu', title: '4. AI Agents & GPU Fleets', lessons: [13, 14] },
  { id: 'orchestration', title: '5. Orchestration', lessons: [15, 16] },
];
